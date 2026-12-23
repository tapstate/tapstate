package io.tapstate.adapters.mongostore;

import com.mongodb.ReadConcern;
import com.mongodb.ReadPreference;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import io.tapstate.core.validation.ValidationOwner;
import io.tapstate.spi.store.ValidationClaims;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.StorageBinding;
import org.bson.Document;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import static io.tapstate.adapters.mongostore.MongoValidationPreparationFacts.*;

/** CONFIG authority for validation-only first creation; production preparation and models are never consulted. */
final class MongoValidationPreparations {
    private static final TransactionOptions TRANSACTION = TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT)
            .writeConcern(WriteConcern.MAJORITY.withJournal(true)).readPreference(ReadPreference.primary()).build();
    private final MongoClient client;
    private final MongoDatabase database;
    private final String clusterId;
    private final MongoStorageBindingStore bindings;
    private final MongoConfigurationArtifactStore artifacts;
    private final Runnable active;

    MongoValidationPreparations(MongoClient client, MongoDatabase database, String clusterId, MongoStorageBindingStore bindings,
            MongoConfigurationArtifactStore artifacts, Runnable active) {
        this.client = Objects.requireNonNull(client); this.database = Objects.requireNonNull(database); this.clusterId = Objects.requireNonNull(clusterId);
        this.bindings = Objects.requireNonNull(bindings); this.artifacts = Objects.requireNonNull(artifacts); this.active = Objects.requireNonNull(active);
        if (!bindings.belongsTo(client, database.getName()) || !artifacts.belongsTo(client, database.getName())) throw new IllegalArgumentException("validation preparation needs the original CONFIG client");
    }

    /** A descriptor is not authority. Only this native object can carry a one-time first-attempt right. */
    static final class Permission {
        private final MongoValidationPreparations owner;
        private final Subject subject;
        private final boolean first;
        private final AtomicBoolean attempted = new AtomicBoolean();
        private Permission(MongoValidationPreparations owner, Subject subject, boolean first) { this.owner = owner; this.subject = subject; this.first = first; }
        Subject subject() { return subject; }
        boolean consumeFirstAttempt() { return first && attempted.compareAndSet(false, true); }
        State requireCurrent() { return owner.require(this, false); }
        State requireComplete() { return owner.require(this, true); }
        void registerCountOwner(ValidationOwner selected) { owner.registerCountOwner(this, selected); }
        StorageBinding binding() { return owner.binding(subject.scope()); }
        @Override public String toString() { return "ValidationPreparation[original]"; }
    }
    static final class Closing {
        private final MongoValidationPreparations owner;
        private final String pipeline;
        private final UUID generation;
        private final UUID operation;
        private Closing(MongoValidationPreparations owner, String pipeline, UUID generation, UUID operation) {
            this.owner = owner; this.pipeline = pipeline; this.generation = generation; this.operation = operation;
        }
        State requireCurrent() { return owner.requireClosing(this); }
        UUID operation() { return operation; }
        void requireReportsClosed() { owner.requireReportsClosed(this); }
        StorageBinding binding() {
            var state = requireCurrent(); if (state.subject() == null) throw fenced(); return owner.binding(state.subject().scope());
        }
        @Override public String toString() { return "ValidationClosing[original]"; }
    }

    /** Fixed native authority: closing can settle original work but can never admit another run. */
    static final class Authority {
        private final Permission permission;
        private final Closing closing;
        private final Subject subject;
        private final ValidationOwner countOwner;
        // Entry points validate the original before publishing the store.
        Authority(Permission permission) { this(permission, null); }
        Authority(Permission permission, ValidationOwner countOwner) {
            this.permission = Objects.requireNonNull(permission); this.closing = null;
            this.subject = permission.subject();
            this.countOwner = countOwner;
        }
        Authority(Closing closing) {
            this.permission = null; this.closing = Objects.requireNonNull(closing);
            var state = closing.requireCurrent();
            this.subject = state.subject();
            this.countOwner = null;
        }
        Subject subject() { if (subject == null) throw fenced(); return subject; }
        String pipelineId() { return permission == null ? closing.pipeline : subject.pipelineId(); }
        boolean closing() { return closing != null; }
        boolean manualCount() { return countOwner != null; }
        void require(boolean admission) {
            if (permission != null) permission.requireComplete();
            else {
                if (admission) throw fenced(); var state = closing.requireCurrent();
                if (!Objects.equals(subject, state.subject()) || state.phase() == Phase.CLOSED || subject == null) throw fenced();
            }
        }
        StorageBinding binding() {
            if (permission != null) return permission.owner.requireCompleteBinding(permission);
            require(false);
            return closing.binding();
        }
        private MongoValidationPreparations owner() { return permission == null ? closing.owner : permission.owner; }
        void enter(MongoClient client, MongoDatabase database, ClientSession session, boolean admission) {
            enter(client, database, session, admission, false);
        }
        void enterCountStartRead(MongoClient client, MongoDatabase database, ClientSession session) {
            if (!manualCount()) throw fenced();
            enter(client, database, session, false, true);
        }
        private void enter(MongoClient client, MongoDatabase database, ClientSession session, boolean admission, boolean countStartRead) {
            var owner = owner(); owner.active.run();
            if (owner.client != client || !owner.database.getName().equals(database.getName())) throw fenced();
            var row = owner.mapping(session, pipelineId()); var state = owner.state(row, pipelineId());
            if (!Objects.equals(subject, state.subject())) throw fenced();
            if (subject != null) {
                // Only the report observation reuses a previously admitted binding. Writes retain the full check.
                if (countStartRead) {
                    if (!owner.bindings.admittedCachePreparation(session).map(value -> value.businessScope().equals(subject.scope()))
                            .orElse(false)) throw fenced();
                } else owner.requireBinding(session, subject.scope());
            }
            if (permission != null) {
                if (countOwner == null) owner.requireDefinition(session, pipelineId());
                else owner.requireDefinition(session, pipelineId(), row);
                if (state.phase() != Phase.COMPLETE || state.closingOperationId() != null) throw fenced();
            } else {
                if (admission) throw fenced(); requireClosing(state, closing);
            }
            if (admission) {
                requireCountOwner(row, countOwner);
                owner.replace(session, row, state.change(state.phase(), state.subject(), state.closingOperationId(), state.previous()));
            }
        }
        void fenceCountWrite(ClientSession session, ValidationOwner expected) {
            if (countOwner == null) return;
            var owner = owner();
            var row = owner.mapping(session, pipelineId());
            requireCountOwner(row, expected);
            var state = owner.state(row, pipelineId());
            owner.replace(session, row, state.change(state.phase(), state.subject(), state.closingOperationId(), state.previous()));
        }
        private void requireCountOwner(Document row, ValidationOwner expected) {
            if (countOwner != null && (!countOwner.equals(expected)
                    || !epoch(subject, expected).equals(row.get("validationCountOwner")))) throw fenced();
        }
        void requireCountIdentity(ValidationOwner expected) {
            if (countOwner != null && !countOwner.equals(expected)) throw fenced();
        }
        void requireCountStartOwner(ClientSession session, ValidationOwner expected) {
            if (countOwner != null) requireCountStartOwner(owner().mapping(session, pipelineId()), expected);
        }
        void requireCountStartOwner(Document row, ValidationOwner expected) {
            requireCountOwner(row, expected);
        }
        void requireStart(io.tapstate.spi.store.ValidationReportAdmission.Start start, boolean closed) {
            requireStart(start, closed, false);
        }
        boolean requireBornStart(io.tapstate.spi.store.ValidationReportAdmission.Start start) { return requireStart(start, false, true); }
        boolean currentResources(ClientSession session, io.tapstate.core.validation.ValidationTaskSpec spec) {
            if (!pipelineId().equals(spec.pipelineId())) throw fenced();
            return MongoValidationAdmissionStore.matchingResources(owner().artifacts.versionsInTransaction(session, spec.dependencyHashes().keySet()), spec);
        }
        boolean savedDelay(io.tapstate.spi.store.ValidationControlStore.Delay change) {
            var start = change.run().admission();
            if (start == null || !pipelineId().equals(start.task().pipelineId()) || !owner().clusterId.equals(start.task().clusterId())) throw fenced();
            var owner = owner(); var store = new MongoValidationAdmissionStore(owner.client, owner.database, owner.clusterId, owner.active, this);
            return store.transaction(session -> store.savedDelayInTransaction(session, start, change.schedulingRevision(), change.commandId(), change.firstCheckDelayMillis()));
        }
        // Check the immutable run and the current permission in the same CONFIG snapshot.
        // Each side of the CACHE transaction obtains a new snapshot, including after an unknown write.
        boolean requireDirectStart(io.tapstate.spi.store.ValidationControlStore.Run run, boolean born) {
            var start = run.admission();
            if (permission == null || manualCount() || start == null || !pipelineId().equals(start.task().pipelineId())
                    || !owner().clusterId.equals(start.task().clusterId())) throw fenced();
            var owner = owner();
            var store = new MongoValidationAdmissionStore(owner.client, owner.database, owner.clusterId, owner.active, this);
            return owner.transaction(session -> {
                MongoValidationSchema.requireMutationReady(owner.database, session);
                var mapping = owner.mapping(session, pipelineId());
                var state = owner.state(mapping, pipelineId());
                requireSubject(state, subject);
                owner.requireBinding(session, subject.scope());
                owner.requireDefinition(session, pipelineId(), mapping);
                if (state.phase() != Phase.COMPLETE || state.closingOperationId() != null) throw fenced();
                return store.requireDirectStart(session, start, run.snapshot(), born);
            });
        }
        boolean requireRunSnapshot(io.tapstate.spi.store.ValidationReportAdmission.Start start, io.tapstate.core.validation.ValidationRunSpec snapshot) {
            if (start == null || !pipelineId().equals(start.task().pipelineId()) || !owner().clusterId.equals(start.task().clusterId())) throw fenced();
            var owner = owner(); var store = new MongoValidationAdmissionStore(owner.client, owner.database, owner.clusterId, owner.active, this);
            return store.transaction(session -> store.requireRunSnapshotInTransaction(session, start, snapshot));
        }
        void settleSuccessHandoff(io.tapstate.spi.store.ValidationReportAdmission.Start original, CacheBusinessScope scope,
                MongoValidationControlStore.HandoffEvidence evidence) {
            var owner = owner();
            var store = new MongoValidationAdmissionStore(owner.client, owner.database, owner.clusterId, owner.active, this);
            store.transaction(session -> new MongoValidationSuccessHandoffStore(owner.database, owner.clusterId)
                    .settle(session, original, scope, evidence));
        }

        boolean closedWithoutReport(io.tapstate.spi.store.ValidationReportAdmission.Start start) {
            return closedWithoutReport(start, false);
        }
        boolean closedWithoutReport(io.tapstate.spi.store.ValidationReportAdmission.Start start, boolean expiring) {
            if(start==null||!pipelineId().equals(start.task().pipelineId())||!owner().clusterId.equals(start.task().clusterId()))throw fenced();
            var owner=owner();var store=new MongoValidationAdmissionStore(owner.client,owner.database,owner.clusterId,owner.active,this);
            return store.transaction(session->{
                var task = store.requireOriginalInTransaction(session, start, true);
                if (expiring && MongoValidationAdmissionStore.protectsCurrentFull(task, start)) return false;
                return SystemCollections.VALIDATION_REPORTS.on(owner.database).find(session,new Document("_id",MongoValidationAdmissionStore.reportId(start.run())))
                        .projection(new Document("_id",1)).first()==null;
            });
        }
        private boolean requireStart(io.tapstate.spi.store.ValidationReportAdmission.Start start, boolean closed, boolean born) {
            if (start == null || !pipelineId().equals(start.task().pipelineId()) || !owner().clusterId.equals(start.task().clusterId())) throw fenced();
            var owner = owner();
            var store = new MongoValidationAdmissionStore(owner.client, owner.database, owner.clusterId, owner.active, this);
            if (born && manualCount()) return store.requireCountStartSnapshot(start);
            return store.transaction(session -> {
                if (!closed) requireCountStartOwner(session, start.run().owner());
                if (born) return store.requireBornInTransaction(session, start);
                store.requireOriginalInTransaction(session, start, closed);
                return false;
            });
        }
    }

    State read(String pipeline) { return transaction(session -> state(mapping(session, pipeline), pipeline)); }

    MongoValidationPreparations guardedBy(Runnable local) {
        Objects.requireNonNull(local);
        return new MongoValidationPreparations(client, database, clusterId, bindings, artifacts, () -> { active.run(); local.run(); });
    }

    /** Collapses unissued validation retirement (no subject and no unfinished tasks) into one CONFIG transaction. */
    boolean tryFastRetireUnissued(io.tapstate.spi.store.PipelineRetirementPreparation original) {
        MongoPipelineRetirements.requireOriginalActive(original);
        if (!MongoPipelineRetirements.belongsTo(original, client, database, clusterId)) return false;
        return StoreIo.call(() -> {
            active.run();
            try (var session = client.startSession()) {
                return session.withTransaction(() -> fastRetireUnissuedInTransaction(session, original), TRANSACTION);
            }
        });
    }

    private boolean fastRetireUnissuedInTransaction(ClientSession session,
            io.tapstate.spi.store.PipelineRetirementPreparation original) {
        active.run();
        var schema = SystemCollections.SCHEMA_MIGRATIONS.on(database)
                .find(session, new Document("_id", "config")).first();
        if (!MongoValidationSchema.configurationDeclaresValidation(schema)) {
            return false;
        }
        var row = MongoPipelineRetirements.requireOriginalPendingInTransaction(session, original);
        String pipeline = original.request().scope().pipelineId();
        if (pipeline == null || pipeline.isBlank() || pipeline.length() > 512) throw fenced();
        var marker = MongoValidationSchema.readyConfiguration(schema);
        if (!clusterId.equals(MongoValidationSchema.scope(marker).clusterId())) throw unreadable();
        var current = state(row, pipeline);
        if (current.closingOperationId() == null) throw fenced();
        boolean hasUnfinished = SystemCollections.VALIDATION_TASKS.on(database)
                .find(session, unfinishedReports(clusterId, pipeline)).limit(1).first() != null;
        if (current.phase() == Phase.CLOSED) return !hasUnfinished;
        if (current.subject() != null || hasUnfinished) return false;
        var next = current.change(Phase.CLOSED, null, current.closingOperationId(), current.previous());
        replace(session, row, next);
        active.run();
        return true;
    }

    Closing forRetirement(io.tapstate.spi.store.PipelineRetirementPreparation original) {
        MongoPipelineRetirements.requireOriginalPending(original);
        return transaction(session -> {
            var request = original.request(); var row = mapping(session, request.scope().pipelineId());
            var fact = MongoPipelineRetirementFacts.read(row);
            if (!"RETIRING".equals(row.get("phase")) || !request.equals(fact.request())) throw fenced();
            var state = state(row, request.scope().pipelineId());
            if (state.closingOperationId() == null) throw fenced();
            return new Closing(this, request.scope().pipelineId(), state.generation(), state.closingOperationId());
        });
    }

    boolean closeReports(Closing closing, int maximum) {
        if (closing == null || closing.owner != this || maximum < 1 || maximum > 20) throw fenced();
        var authority = new Authority(closing);
        var store = new MongoValidationAdmissionStore(client, database, clusterId, active, authority);
        return store.transaction(session -> store.closePipelineInTransaction(session, closing.pipeline, maximum));
    }

    void requireReportsClosed(Closing closing) {
        if (closing == null || closing.owner != this) throw fenced();
        transaction(session -> {
            requireClosing(state(mapping(session, closing.pipeline), closing.pipeline), closing);
            var unfinished = unfinishedReports(clusterId, closing.pipeline);
            var activeTask = new Document("_id.clusterId", clusterId).append("_id.pipelineId", closing.pipeline).append("closed", new Document("$ne", true));
            if (SystemCollections.VALIDATION_TASKS.on(database).find(session, unfinished).limit(1).first() != null
                    || SystemCollections.VALIDATION_TASKS.on(database).find(session, activeTask).limit(1).first() != null) throw fenced();
            return null;
        });
    }

    static void beginRetirement(com.mongodb.client.ClientSession session, MongoDatabase database, String cluster,
            io.tapstate.spi.store.PipelineRetirementRequest original, UUID closingOperation) {
        beginRetirement(session, database, cluster, original, closingOperation, null);
    }

    static void beginRetirement(com.mongodb.client.ClientSession session, MongoDatabase database, String cluster,
            io.tapstate.spi.store.PipelineRetirementRequest original, UUID closingOperation, Document existingRow) {
        if (!validationEnabled(session, database, cluster)) return;
        var rows = SystemCollections.OPERATOR_GENERATIONS.on(database);
        var row = existingRow != null ? existingRow : rows.find(session, new Document("_id", original.scope().pipelineId())).first();
        if (row == null || !(row.get("validationPreparation") instanceof Document value)) throw unreadable();
        var held = decode(value, cluster, original.scope().pipelineId());
        if (held.phase() == Phase.CLOSED) return;
        if (held.closingOperationId() != null || held.subject() != null && !held.subject().scope().equals(
                new CacheBusinessScope(original.scope().clusterId(), original.scope().bindingVersion(), original.scope().cacheIncarnation()))) throw fenced();
        var next = held.change(held.phase(), held.subject(), closingOperation, held.previous());
        if (rows.updateOne(session, new Document("_id", row.get("_id")).append("validationPreparation", value),
                new Document("$set", new Document("validationPreparation", encode(next)))).getMatchedCount() != 1) throw fenced();
    }

    static void requireRetired(com.mongodb.client.ClientSession session, MongoDatabase database, String cluster, String pipeline) {
        requireRetired(session, database, cluster, pipeline, null);
    }

    static void requireRetired(com.mongodb.client.ClientSession session, MongoDatabase database, String cluster, String pipeline,
            Document existingRow) {
        if (!validationEnabled(session, database, cluster)) return;
        var row = existingRow != null ? existingRow
                : SystemCollections.OPERATOR_GENERATIONS.on(database).find(session, new Document("_id", pipeline)).first();
        if (row == null || !(row.get("validationPreparation") instanceof Document value) || decode(value, cluster, pipeline).phase() != Phase.CLOSED) throw fenced();
        if (SystemCollections.VALIDATION_TASKS.on(database).find(session, unfinishedReports(cluster, pipeline)).limit(1).first() != null) throw fenced();
    }

    static Document unfinishedReports(String cluster, String pipeline) {
        var filter = new Document("_id.clusterId", cluster);
        if (pipeline != null) filter.append("_id.pipelineId", pipeline);
        return filter
                .append("$or", List.of(new Document("closed", new Document("$ne", true)),
                        new Document("modes.full.permission.phase", new Document("$in", List.of("OPEN", "BORN"))),
                        new Document("modes.incremental.permission.phase", new Document("$in", List.of("OPEN", "BORN")))));
    }

    static Document openReportPermissions(String cluster, String pipeline) {
        return new Document("_id.clusterId", cluster).append("_id.pipelineId", pipeline).append("$or", List.of(
                new Document("modes.full.permission.phase", new Document("$in", List.of("OPEN", "BORN"))),
                new Document("modes.incremental.permission.phase", new Document("$in", List.of("OPEN", "BORN")))));
    }

    static boolean validationEnabled(com.mongodb.client.ClientSession session, MongoDatabase database, String cluster) {
        var schema = SystemCollections.SCHEMA_MIGRATIONS.on(database).find(session, new Document("_id", "config")).first();
        if (!MongoValidationSchema.configurationDeclaresValidation(schema)) return false;
        var marker = MongoValidationSchema.requireConfiguration(schema, "READY");
        if (!cluster.equals(MongoValidationSchema.scope(marker).clusterId())) throw unreadable(); return true;
    }

    static void requireTaskAuthoringParent(com.mongodb.client.ClientSession session, MongoDatabase database, String cluster, String pipeline) {
        if (!validationEnabled(session, database, cluster)) throw fenced();
        var row = SystemCollections.OPERATOR_GENERATIONS.on(database).find(session, new Document("_id", pipeline)).first();
        var mapping = MongoPipelineStateMappings.decode(pipeline, row);
        if (mapping.phase() == io.tapstate.spi.store.PipelineStateMapping.Phase.RETIRING
                || mapping.phase() == io.tapstate.spi.store.PipelineStateMapping.Phase.RETIRED) throw fenced();
        decode(row.get("validationPreparation", Document.class), cluster, pipeline);
    }

    static UUID taskParentGeneration(com.mongodb.client.ClientSession session,MongoDatabase database,String cluster,String pipeline){return taskParentGeneration(session,database,cluster,pipeline,false);}
    static UUID taskParentGeneration(com.mongodb.client.ClientSession session,MongoDatabase database,String cluster,String pipeline,boolean fence){
        requireTaskAuthoringParent(session,database,cluster,pipeline);
        var row=SystemCollections.OPERATOR_GENERATIONS.on(database).find(session,new Document("_id",pipeline)).first();
        var current=decode(row.get("validationPreparation",Document.class),cluster,pipeline);
        if(current.phase()==Phase.CLOSED||current.closingOperationId()!=null)throw fenced();
        if(fence){
            var next=current.change(current.phase(),current.subject(),null,current.previous());
            var exact=new Document("_id",pipeline).append("validationPreparation",row.get("validationPreparation",Document.class));
            if(SystemCollections.OPERATOR_GENERATIONS.on(database).updateOne(session,exact,new Document("$set",new Document("validationPreparation",encode(next)))).getMatchedCount()!=1)throw fenced();
        }
        return current.generation();
    }

    static void beginCacheReplacement(com.mongodb.client.ClientSession session, MongoDatabase database, String cluster,
            Document original, Document replacement, io.tapstate.spi.store.StorageRecoveryCommands.Plan running) {
        if (!validationEnabled(session, database, cluster)) return;
        String pipeline = original.getString("_id"); var state = decode(original.get("validationPreparation", Document.class), cluster, pipeline);
        var target = new CacheBusinessScope(cluster, running.originalScope().bindingVersion(), running.originalScope().cacheIncarnation());
        if (state.subject() != null && state.subject().scope().equals(target)
                || state.previous() != null && state.previous().subject().scope().equals(target)) throw fenced();
        replacement.put("validationPreparation", encode(state.change(state.phase(), state.subject(), UUID.fromString(running.operationId()), state.previous())));
    }

    /** The original whole-CACHE replacement is the authority; no missing-CACHE observation grants it. */
    static void requireCacheReplacement(com.mongodb.client.ClientSession session, MongoDatabase database, String cluster, String pipeline,
            io.tapstate.spi.store.StorageRecoveryCommands.Plan running) {
        if (running.phase() != io.tapstate.spi.store.StorageRecoveryCommands.Phase.RUNNING
                || running.manifest().selection().extent() != io.tapstate.spi.store.StorageRecoveryCommands.Extent.CLUSTER
                || !running.manifest().affectedPipelineIds().contains(pipeline) || !validationEnabled(session, database, cluster)) throw fenced();
        var row = SystemCollections.OPERATOR_GENERATIONS.on(database).find(session, new Document("_id", pipeline)).first();
        var summary = MongoCacheRecoveryFacts.read(row).orElseThrow(MongoValidationPreparations::fenced);
        var state = decode(row.get("validationPreparation", Document.class), cluster, pipeline);
        if (!summary.recoveryId().equals(running.operationId()) || !summary.targetScope().cacheIncarnation().equals(running.originalScope().cacheIncarnation())
                || !Objects.equals(state.closingOperationId(), UUID.fromString(running.operationId()))) throw fenced();
    }

    static void completeCacheReplacement(com.mongodb.client.ClientSession session, MongoDatabase database, String cluster,
            io.tapstate.spi.store.StorageRecoveryCommands.Plan running, Map<String, UUID> generations) {
        if (!validationEnabled(session, database, cluster)) return;
        var marker = MongoValidationSchema.requireConfiguration(SystemCollections.SCHEMA_MIGRATIONS.on(database)
                .find(session, new Document("_id", "config")).first(), "READY");
        var target = new CacheBusinessScope(cluster, running.originalScope().bindingVersion(), running.originalScope().cacheIncarnation());
        if (!target.equals(MongoValidationSchema.scope(marker)) || !running.operationId().equals(marker.get("operationId"))) throw fenced();
        for (String pipeline : running.manifest().affectedPipelineIds()) {
            requireCacheReplacement(session, database, cluster, pipeline, running);
            MongoValidationAdmissionStore.requireClosedPipelinePermissions(session, database, cluster, pipeline);
            var rows = SystemCollections.OPERATOR_GENERATIONS.on(database); var row = rows.find(session, new Document("_id", pipeline)).first();
            var next = new State(Objects.requireNonNull(generations.get(pipeline)), 0, Phase.UNASSIGNED, null, null, null);
            if (rows.updateOne(session, row, new Document("$set", new Document("validationPreparation", encode(next)))).getMatchedCount() != 1) throw fenced();
        }
    }

    UUID currentGeneration(String pipeline, CacheBusinessScope expected) {
        return transaction(session -> {
            requireDefinition(session, pipeline); requireBinding(session, expected);
            var current = state(mapping(session, pipeline), pipeline);
            if (current.closingOperationId() != null || current.phase() == Phase.CLOSED) throw fenced();
            return current.generation();
        });
    }

    Permission loadComplete(String pipeline,CacheBusinessScope expected){
        return transaction(session->{
            requireDefinition(session,pipeline);requireBinding(session,expected);
            var current=state(mapping(session,pipeline),pipeline);
            if(current.phase()!=Phase.COMPLETE||current.closingOperationId()!=null||!current.subject().scope().equals(expected))throw fenced();
            return new Permission(this,current.subject(),false);
        });
    }

    Permission issue(String pipeline, CacheBusinessScope expected) {
        Objects.requireNonNull(expected); UUID preparation = UUID.randomUUID();
        return transaction(session -> {
            requireDefinition(session, pipeline); requireBinding(session, expected);
            var row = mapping(session, pipeline); var current = state(row, pipeline);
            if (current.closingOperationId() != null || current.phase() == Phase.CLOSED) throw fenced();
            if (current.phase() == Phase.ISSUED || current.phase() == Phase.COMPLETE) {
                if (!current.subject().scope().equals(expected)) throw fenced(); return new Permission(this, current.subject(), false);
            }
            var subject = new Subject(expected, pipeline, current.generation(), preparation);
            replace(session, row, current.change(Phase.ISSUED, subject, null, current.previous()));
            return new Permission(this, subject, true);
        });
    }

    Permission complete(Permission permission, MongoValidationCachePreparations.Proof proof) {
        requireOwned(permission);
        var subject = permission.subject();
        var claim = proof.initialClaim(subject);
        // An initial COUNT claim is available only from the acknowledged CACHE birth transaction.
        // CONFIG completion still competes with retirement on the original preparation row.
        if (claim == null) proof.requirePrepared(subject);
        var initialOwner = claim == null ? null : ValidationClaims.owner(subject.pipelineId(), claim);
        transaction(session -> {
            final Document row;
            if (initialOwner == null) {
                requireDefinition(session, subject.pipelineId());
                requireBinding(session, subject.scope());
                row = mapping(session, subject.pipelineId());
            } else {
                row = mapping(session, subject.pipelineId());
                requireDefinition(session, subject.pipelineId(), row);
                requireBinding(session, subject.scope());
            }
            var current = state(row, subject.pipelineId());
            requireSubject(current, subject); if (current.closingOperationId() != null) throw fenced();
            if (current.phase() == Phase.COMPLETE && initialOwner == null) return null;
            if (current.phase() != Phase.ISSUED && current.phase() != Phase.COMPLETE) throw fenced();
            var next = current.change(Phase.COMPLETE, current.subject(), null, current.previous());
            if (initialOwner == null) replace(session, row, next);
            else writeCountOwner(session, row, next, initialOwner);
            return null;
        });
        if (initialOwner == null) proof.requirePrepared(subject);
        permission.requireComplete(); return new Permission(this, subject, false);
    }

    void registerCountOwner(Permission original, ValidationOwner selected) {
        requireOwned(original);
        transaction(session -> {
            var subject = original.subject();
            var row = mapping(session, subject.pipelineId());
            requireDefinition(session, subject.pipelineId(), row);
            requireBinding(session, subject.scope());
            var current = state(row, subject.pipelineId());
            requireSubject(current, subject);
            if (current.phase() != Phase.COMPLETE || current.closingOperationId() != null) throw fenced();
            writeCountOwner(session, row, current.change(Phase.COMPLETE, subject, null, current.previous()), selected);
            return null;
        });
    }

    private static Document epoch(Subject subject, ValidationOwner owner) {
        if (!subject.pipelineId().equals(owner.pipelineId()) || !subject.scope().clusterId().equals(owner.clusterId())) throw fenced();
        var epoch = new Document("formatVersion", 1).append("generation", subject.generation().toString())
                .append("preparationId", subject.preparationId().toString())
                .append("nodeId", owner.nodeId()).append("bootId", owner.bootId())
                .append("claimGeneration", owner.claimGeneration()).append("executionGeneration", owner.executionGeneration())
                .append("topologyRevision", owner.topologyRevision());
        if (new org.bson.RawBsonDocument(epoch, new org.bson.codecs.DocumentCodec()).getByteBuffer().remaining() > 1024) throw fenced();
        return epoch;
    }

    private void writeCountOwner(ClientSession session, Document row, State next, ValidationOwner selected) {
        var expected = epoch(next.subject(), selected);
        var prior = row.get("validationCountOwner", Document.class);
        if (expected.equals(prior)) return;
        if (prior != null && expected.get("generation").equals(prior.get("generation"))
                && expected.get("preparationId").equals(prior.get("preparationId"))
                && (!(prior.get("claimGeneration") instanceof Long claim) || claim >= selected.claimGeneration()
                || !(prior.get("executionGeneration") instanceof Long execution) || execution >= selected.executionGeneration()))
            throw fenced();
        var filter = new Document("_id", row.get("_id")).append("validationPreparation", row.get("validationPreparation"));
        var changes = new Document("validationPreparation", encode(next)).append("validationCountOwner", expected);
        if (SystemCollections.OPERATOR_GENERATIONS.on(database).updateOne(session, filter,
                new Document("$set", changes)).getMatchedCount() != 1) throw fenced();
    }

    Closing beginClose(String pipeline, UUID expectedGeneration, UUID operation) {
        Objects.requireNonNull(expectedGeneration); Objects.requireNonNull(operation);
        return transaction(session -> {
            var row = mapping(session, pipeline); var current = state(row, pipeline);
            if (!current.generation().equals(expectedGeneration)) throw fenced();
            if (current.phase() == Phase.CLOSED) return new Closing(this, pipeline, expectedGeneration, current.closingOperationId());
            requireDefinition(session, pipeline);
            if (current.closingOperationId() != null && !current.closingOperationId().equals(operation)) throw fenced();
            if (current.closingOperationId() == null) replace(session, row, current.change(current.phase(), current.subject(), operation, current.previous()));
            return new Closing(this, pipeline, expectedGeneration, operation);
        });
    }

    State finishClose(Closing closing, MongoValidationCachePreparations.Proof proof) {
        if (closing == null || closing.owner != this) throw fenced();
        var before = closing.requireCurrent(); if (before.phase() == Phase.CLOSED) { requireReportsClosed(closing); return before; }
        Receipt receipt = before.subject() == null ? before.previous() : Objects.requireNonNull(proof, "original CACHE closure").requireClosed(before.subject());
        if (before.phase() == Phase.COMPLETE && receipt.outcome() != Outcome.RETIRED) throw unreadable();
        return transaction(session -> {
            var row = mapping(session, closing.pipeline); var current = state(row, closing.pipeline); requireClosing(current, closing);
            if (current.phase() == Phase.CLOSED) return current;
            if (current.phase() == Phase.COMPLETE && receipt.outcome() != Outcome.RETIRED) throw unreadable();
            // Parent closure is not final while any original report creation/publication permission remains open.
            var tasks = SystemCollections.VALIDATION_TASKS.on(database);
            var unfinished = unfinishedReports(clusterId, closing.pipeline);
            if (tasks.find(session, unfinished).limit(1).first() != null) throw fenced();
            var next = current.change(Phase.CLOSED, current.subject(), closing.operation, receipt); replace(session, row, next); return next;
        });
    }

    /** Explicit new intent only: ordinary issue/read never reopens a closed generation. */
    State restartClosed(String pipeline, UUID expectedGeneration, long expectedRevision) {
        UUID generation = UUID.randomUUID();
        return transaction(session -> {
            requireDefinition(session, pipeline); var row = mapping(session, pipeline); var current = state(row, pipeline);
            if (current.phase() != Phase.CLOSED || !current.generation().equals(expectedGeneration) || current.revision() != expectedRevision) throw fenced();
            var next = new State(generation, 0, Phase.UNASSIGNED, null, null, current.previous());
            replace(session, row, next); return next;
        });
    }

    private State require(Permission permission, boolean complete) {
        requireOwned(permission);
        return transaction(session -> {
            var subject = permission.subject();
            requireDefinition(session, subject.pipelineId());
            requireBinding(session, subject.scope());
            return requirePermission(session, subject, complete);
        });
    }
    private StorageBinding requireCompleteBinding(Permission permission) {
        requireOwned(permission);
        return transaction(session -> {
            var subject = permission.subject();
            requireDefinition(session, subject.pipelineId());
            var loaded = bindings.readForTransaction(session).loaded().orElseThrow(MongoValidationPreparations::fenced);
            if (!clusterId.equals(subject.scope().clusterId()) || !loaded.cachePreparation().businessScope().equals(subject.scope())) throw fenced();
            requirePermission(session, subject, true);
            return loaded.binding();
        });
    }
    private State requirePermission(ClientSession session, Subject subject, boolean complete) {
        var current = state(mapping(session, subject.pipelineId()), subject.pipelineId());
        requireSubject(current, subject);
        if (current.closingOperationId() != null || current.phase() != Phase.COMPLETE && (complete || current.phase() != Phase.ISSUED)) throw fenced();
        return current;
    }
    private State requireClosing(Closing closing) {
        if (closing == null || closing.owner != this) throw fenced();
        return transaction(session -> { var current = state(mapping(session, closing.pipeline), closing.pipeline); requireClosing(current, closing); return current; });
    }
    private static void requireClosing(State state, Closing closing) {
        if (!state.generation().equals(closing.generation) || !closing.operation.equals(state.closingOperationId())) throw fenced();
    }
    private void requireOwned(Permission permission) { if (permission == null || permission.owner != this) throw fenced(); }
    private static void requireSubject(State state, Subject expected) { if (!expected.equals(state.subject())) throw fenced(); }
    private void requireDefinition(ClientSession session, String pipeline) {
        requirePipelineArtifact(session, pipeline);
        requireActiveMapping(mapping(session, pipeline));
    }
    private void requireDefinition(ClientSession session, String pipeline, Document row) {
        requirePipelineArtifact(session, pipeline);
        requireActiveMapping(row);
    }
    private void requirePipelineArtifact(ClientSession session, String pipeline) {
        if (!(artifacts.getInTransaction(session, pipeline).orElseThrow(MongoValidationPreparations::fenced) instanceof PipelineResource)) throw fenced();
    }
    private static void requireActiveMapping(Document row) {
        if (!(row.get("phase") instanceof String phase) || !Set.of("ACTIVE", "REBUILDING").contains(phase)) throw fenced();
    }
    private void requireBinding(ClientSession session, CacheBusinessScope expected) {
        if (!clusterId.equals(expected.clusterId()) || !bindings.cachePreparationForTransaction(session).map(value -> value.businessScope().equals(expected)).orElse(false)) throw fenced();
    }
    private StorageBinding binding(CacheBusinessScope expected) {
        return transaction(session -> { requireBinding(session, expected); return bindings.loadForTransaction(session).orElseThrow(MongoValidationPreparations::fenced); });
    }
    private Document mapping(ClientSession session, String pipeline) {
        if (pipeline == null || pipeline.isBlank() || pipeline.length() > 512) throw fenced();
        var row = SystemCollections.OPERATOR_GENERATIONS.on(database).find(session, new Document("_id", pipeline)).first();
        if (row == null) throw unreadable(); return row;
    }
    private State state(Document row, String pipeline) {
        if (!(row.get("validationPreparation") instanceof Document value)) throw unreadable(); return decode(value, clusterId, pipeline);
    }
    private void replace(ClientSession session, Document row, State next) {
        if (SystemCollections.OPERATOR_GENERATIONS.on(database).updateOne(session,
                new Document("_id", row.get("_id")).append("validationPreparation", row.get("validationPreparation")),
                new Document("$set", new Document("validationPreparation", encode(next)))).getMatchedCount() != 1) throw fenced();
    }
    private <T> T transaction(Function<ClientSession, T> work) {
        return StoreIo.call(() -> { active.run(); MongoValidationSchema.requireReady(database, true); try (var session = client.startSession()) {
            var committed = session.withTransaction(() -> {
                active.run();
                var schema = MongoValidationSchema.requireConfiguration(SystemCollections.SCHEMA_MIGRATIONS.on(database)
                        .find(session, new Document("_id", "config")).first(), "READY");
                if (!clusterId.equals(MongoValidationSchema.scope(schema).clusterId())) throw unreadable();
                var result = work.apply(session); active.run(); return result;
            }, TRANSACTION);
            MongoValidationSchema.requireReady(database, true); active.run(); return committed;
        } });
    }
    static TapstateException fenced() { return new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null); }
}
