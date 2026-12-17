package io.tapstate.adapters.mongostore;

import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SrsCaptureCheckpoint;
import io.tapstate.spi.store.SrsChainState;
import io.tapstate.spi.store.SrsChainStore;
import io.tapstate.spi.store.SrsModelKey;
import io.tapstate.spi.store.SrsRetentionPolicy;
import io.tapstate.spi.store.SrsTableCheckpoint;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadClaimReading;
import org.bson.Document;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashSet;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;

/** Chain control and exact logged-capture checkpoints share the original capture claim transaction. */
public final class MongoSrsChainStore implements SrsChainStore {
    private static final String RETENTION_POLICY = "retentionPolicy";
    private static final String RETAINED_CHAIN_FIELD = "chain";
    private static final String RETAINED_CHAIN_PATH = "_id." + RETAINED_CHAIN_FIELD;
    private static final TransactionOptions TRANSACTION = TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT)
            .writeConcern(WriteConcern.MAJORITY.withJournal(true)).build();
    private final MongoClient client;
    private final MongoDatabase database;
    private final CacheBusinessScope scope;
    private final Runnable requireActive;
    private final Runnable requireStructure;
    private final MongoSrsLease appendLease;
    private final MongoSrsLease controlLease;
    private final MongoSrsControlProofs controlProofs;
    private final MongoSrsModelStore models;
    private final MongoSrsLogStore log;

    public MongoSrsChainStore(MongoClient client, MongoDatabase database, CacheBusinessScope scope) {
        this(client, database, scope, () -> {});
    }
    private MongoSrsChainStore(MongoClient client, MongoDatabase database, CacheBusinessScope scope, Runnable requireActive) {
        this(client, database, scope, requireActive, () -> {});
    }
    MongoSrsChainStore(MongoClient client, MongoDatabase database, CacheBusinessScope scope, Runnable requireActive, Runnable requireStructure) {
        this(client, database, scope, requireActive, requireStructure, MongoSrsLease.perTransaction());
    }

    MongoSrsChainStore(MongoClient client, MongoDatabase database, CacheBusinessScope scope, Runnable requireActive,
            Runnable requireStructure, MongoSrsLease appendLease) {
        this(client,database,scope,requireActive,requireStructure,appendLease,new MongoSrsControlProofs());
    }
    MongoSrsChainStore(MongoClient client,MongoDatabase database,CacheBusinessScope scope,Runnable requireActive,
            Runnable requireStructure,MongoSrsLease appendLease,MongoSrsControlProofs proofs){
        this.controlProofs=proofs;
        this.appendLease = Objects.requireNonNull(appendLease, "appendLease");
        this.controlLease = appendLease.fork();
        this.client = Objects.requireNonNull(client, "client"); this.database = Objects.requireNonNull(database, "database");
        this.scope = Objects.requireNonNull(scope, "scope"); this.requireActive = Objects.requireNonNull(requireActive, "requireActive");
        this.requireStructure = Objects.requireNonNull(requireStructure, "requireStructure");
        this.models = new MongoSrsModelStore(client, database, scope, requireActive, requireStructure, appendLease);
        this.log = new MongoSrsLogStore(client, SystemCollections.SRS_EVENTS.on(database), SystemCollections.SRS_LOG_BOUNDS.on(database),
                SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database), models);
    }
    @Override public MongoSrsChainStore guardedBy(Runnable additional) {
        Objects.requireNonNull(additional, "requireActive");
        return new MongoSrsChainStore(client, database, scope, () -> { requireActive.run(); additional.run(); }, requireStructure, appendLease,controlProofs);
    }
    @Override public SrsChainState prepare(String chain, String retention, WorkloadClaimFence fence) {
        requireName(chain);
        return transaction(session -> {
            prove(session, fence);
            Document existing = requireRoot(session, chain);
            var capture = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database).find(session,
                    new Document("_id",MongoWorkloadClaimStore.id(fence.key()))).first();
            var preparation=MongoCaptureCachePreparations.requirePreparation(capture,fence.key(),scope);
            if(preparation.mode()!=io.tapstate.spi.store.CapturePreparation.Mode.SHARED_SRS || !chain.equals(preparation.chainId())) throw fenced();
            requireCapture(existing,fence);
            return state(session,existing);
        });
    }
    static Document initialRow(CacheBusinessScope scope,String chain,String retention,WorkloadClaimFence fence) {
        return new Document("_id", chain).append("formatVersion", 1).append("cacheIncarnation", scope.cacheIncarnation())
                .append("captureId", fence.key().resourceId()).append("captureFence", WorkloadClaimDocuments.stored(fence))
                .append("retention", retention).append("epoch", 0L).append("requestedTables", List.of())
                .append("servingTables", List.of()).append("modelContextHeads", List.of()).append("modelWriteFence", 0L)
                .append("checkpointRevision", 0L).append("checkpoint", null).append("checkpointAt", null).append("consumerCount", 0L).append("consumerRevision", 0L)
                .append("resumeOverride", null);
    }
    @Override public Optional<SrsChainState> load(String chain) {
        requireName(chain);
        return transaction(session -> {
            Document row = root(session, chain);
            if (row == null) {
                if (hasRetainedFacts(session, chain)) throw unproven(chain);
                return Optional.empty();
            }
            return Optional.of(readState(session,row,true));
        });
    }

    @Override public Map<String, Status> statuses(Set<String> chains) {
        if (chains.isEmpty()) return Map.of();
        chains.forEach(MongoSrsChainStore::requireName);
        return transaction(session -> {
            var result = new HashMap<String, Status>();
            var cold = new LinkedHashMap<Document, SrsChainState>();
            for (var row : SystemCollections.SRS_CHAINS.on(database)
                    .find(session, new Document("_id", new Document("$in", chains)))) {
                var state = decode(row);
                if (!controlLease.enabled() || !referencesProved(row, controlFingerprint(row))) cold.put(row, state);
                result.put(state.miningChainId(), new Status(state.captureId(), state.checkpoint() != null,
                        readRetentionPolicy(row).filter(SrsRetentionPolicy::trimOnly).isPresent()));
            }
            proveStatusReferences(session, cold);
            var missing = new HashSet<>(chains);
            missing.removeAll(result.keySet());
            if (!missing.isEmpty()) {
                for (var table : List.of(SystemCollections.SRS_MODELS, SystemCollections.SRS_MODEL_CONTEXTS,
                        SystemCollections.SRS_CONSUMERS, SystemCollections.CACHE_SRS_CONSUMER_OFFSETS)) {
                    var retained = table.on(database).find(session, new Document(RETAINED_CHAIN_PATH, new Document("$in", missing)))
                            .projection(new Document(RETAINED_CHAIN_PATH, 1)).first();
                    if (retained != null) throw unproven(retained.get("_id", Document.class).getString(RETAINED_CHAIN_FIELD));
                }
            }
            return Map.copyOf(result);
        });
    }

    private void proveStatusReferences(ClientSession session, Map<Document, SrsChainState> cold) {
        if (cold.isEmpty()) return;
        var facts = new MongoSrsReadFacts(session, database, scope, true);
        var checkpoints = new LinkedHashMap<Document, SrsCaptureCheckpoint>();
        var proofs = new HashMap<Document, StatusProof>();
        cold.forEach((row, state) -> {
            checkpoints.put(row, state.checkpoint());
            if (controlLease.enabled()) proofs.put(row, new StatusProof(
                    WorkloadClaimDocuments.readCapture(row.get("captureFence", Document.class)), beginReferences()));
        });
        facts.prefetchStatusCheckpoints(checkpoints);
        cold.forEach((row, state) -> validateReferences(session, row, state, true, facts, null, false));
        if (proofs.isEmpty()) return;

        var keys = proofs.values().stream().map(proof -> proof.fence().key()).distinct().toList();
        var claims = new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database))
                .inStrictSession(session).readAllSharingParents(keys);
        proofs.forEach((row, proof) -> {
            WorkloadClaimReading claim = claims.get(proof.fence().key());
            if (claim != null && claim.leased() && proof.fence().equals(WorkloadClaimFence.from(claim.claim()))) {
                rememberReferences(row, controlFingerprint(row), proof.check(), claim.leaseRemaining().toMillis());
            }
        });
    }

    private record StatusProof(WorkloadClaimFence fence, ReferenceCheck check) {}

    @Override public boolean serves(String chain, String captureId, String table) {
        requireName(chain);
        return transaction(session -> SystemCollections.SRS_CHAINS.on(database).find(session,
                        new Document("_id", chain).append("cacheIncarnation", scope.cacheIncarnation())
                                .append("captureId", captureId).append("servingTables", table)
                                .append("recoveryControl", new Document("$exists", false)))
                .projection(new Document("_id", 1)).first() != null);
    }

    @Override public Set<String> servingTables(String chain, String captureId, Set<String> candidates) {
        requireName(chain);
        if (candidates.isEmpty()) return Set.of();
        var match = new Document("_id", chain).append("formatVersion", 1)
                .append("cacheIncarnation", scope.cacheIncarnation()).append("captureId", captureId)
                .append("recoveryControl", new Document("$exists", false))
                .append("servingTables", new Document("$type", "array"));
        var wanted = new Document("$literal", List.copyOf(candidates));
        var project = new Document("servingTables", new Document("$setIntersection", List.of("$servingTables", wanted)));
        return transaction(session -> {
            var row = SystemCollections.SRS_CHAINS.on(database).aggregate(session,
                    List.of(new Document("$match", match), new Document("$project", project))).first();
            return row == null ? Set.of() : tableSet(row.get("servingTables"));
        });
    }

    @Override public Optional<SrsRetentionPolicy> retentionPolicy(String chain) {
        requireName(chain);
        return transaction(session -> {
            var root = requireRoot(session, chain);
            decode(root);
            return readRetentionPolicy(root);
        });
    }

    @Override public TrimOnlyPage trimOnlyChains(String afterChain, int limit) {
        if (limit < 1 || limit > 128) throw new IllegalArgumentException("invalid SRS maintenance page size");
        return transaction(session -> {
            var filter = new Document("cacheIncarnation", scope.cacheIncarnation());
            if (afterChain != null) filter.append("_id", new Document("$gt", afterChain));
            var rows = SystemCollections.SRS_CHAINS.on(database).find(session, filter)
                    .sort(new Document("_id", 1)).limit(limit).into(new ArrayList<>());
            var result = new ArrayList<TrimOnlyChain>(rows.size());
            for (var row : rows) {
                if (row.containsKey("recoveryControl") || trimAuthority(row) == null) continue;
                var held = decode(row);
                var policy = readRetentionPolicy(row).orElseThrow(MongoSrsChainStore::unreadable);
                result.add(new TrimOnlyChain(held.miningChainId(), held.captureId(), policy));
            }
            return new TrimOnlyPage(result, rows.size() == limit ? rows.getLast().getString("_id") : null);
        });
    }

    @Override public Optional<SrsRetentionPolicy> setRetentionPolicy(String chain, long expectedRevision,
            Map<String, Integer> effectiveDays, boolean trimOnly, WorkloadClaimFence fence) {
        requireName(chain);
        if (expectedRevision < 0 || expectedRevision == Long.MAX_VALUE) throw new IllegalArgumentException("invalid policy revision");
        var next = new SrsRetentionPolicy(expectedRevision + 1, effectiveDays, trimOnly);
        return transaction(session -> {
            prove(session, fence);
            var row = requireRoot(session, chain);
            var held = decode(row);
            requireCapture(row, fence);
            if (!held.requestedTables().containsAll(next.daysByTable().keySet())) throw unproven(chain);
            var current = readRetentionPolicy(row);
            var original = WorkloadClaimDocuments.readCapture(row.get("captureFence", Document.class));
            var priorTrim = trimAuthority(row);
            // A trim-only owner must be a new tenure. Its live claim excludes all writes by the old reader.
            if (trimOnly ? original.equals(fence) : priorTrim == null ? !original.equals(fence) : priorTrim.equals(fence)) {
                throw fenced();
            }
            if (current.filter(policy -> policy.daysByTable().equals(next.daysByTable()) && policy.trimOnly() == trimOnly)
                    .isPresent() && (!trimOnly || fence.equals(priorTrim))) {
                return current;
            }
            if (current.map(SrsRetentionPolicy::revision).orElse(0L) != expectedRevision) return Optional.empty();
            var days = new java.util.TreeMap<>(next.daysByTable()).entrySet().stream()
                    .map(entry -> new Document("table", entry.getKey()).append("days", entry.getValue())).toList();
            var stored = new Document("revision", next.revision()).append("tables", days).append("trimOnly", trimOnly);
            if (trimOnly) stored.append("trimFence", WorkloadClaimDocuments.stored(fence));
            var replacement = new Document(row).append(RETENTION_POLICY, stored);
            if (!trimOnly && priorTrim != null) replacement.put("captureFence", WorkloadClaimDocuments.stored(fence));
            replace(session, row, replacement);
            return Optional.of(next);
        });
    }

    static Optional<SrsRetentionPolicy> readRetentionPolicy(Document root) {
        if (!root.containsKey(RETENTION_POLICY)) return Optional.empty();
        if (!(root.get(RETENTION_POLICY) instanceof Document policy)
                || !(policy.get("revision") instanceof Long revision) || !(policy.get("trimOnly") instanceof Boolean trimOnly)
                || !(policy.get("tables") instanceof List<?> tables)) throw unreadable();
        if (!policy.keySet().equals(trimOnly
                ? Set.of("revision", "tables", "trimOnly", "trimFence") : Set.of("revision", "tables", "trimOnly"))) throw unreadable();
        if (trimOnly) {
            var authority = trimAuthority(root);
            if (authority == null || !authority.key().resourceId().equals(root.get("captureId"))) throw unreadable();
        }
        var days = new HashMap<String, Integer>();
        for (var value : tables) {
            if (!(value instanceof Document entry) || !entry.keySet().equals(Set.of("table", "days"))
                    || !(entry.get("table") instanceof String table) || !(entry.get("days") instanceof Integer count)
                    || days.putIfAbsent(table, count) != null) throw unreadable();
        }
        try { return Optional.of(new SrsRetentionPolicy(revision, days, trimOnly)); }
        catch (IllegalArgumentException invalid) { throw unreadable(); }
    }

    static WorkloadClaimFence trimAuthority(Document root) {
        var policy = root.get(RETENTION_POLICY, Document.class);
        if (policy == null || !Boolean.TRUE.equals(policy.get("trimOnly"))) return null;
        return WorkloadClaimDocuments.readCapture(policy.get("trimFence", Document.class));
    }

    static void requireCaptureRunning(Document root) {
        if (trimAuthority(root) != null) throw fenced();
    }

    @Override public boolean hasAcceptedPosition(String chain, WorkloadClaimFence capture) {
        requireName(chain);
        return transaction(session -> {
            var row = root(session, chain);
            if (row == null || !WorkloadClaimDocuments.stored(capture).equals(row.get("captureFence"))) return false;
            MongoSrsRecoveryControls.requireOrdinary(row);
            if (readRetentionPolicy(row).filter(SrsRetentionPolicy::trimOnly).isPresent()) return false;
            var held = readState(session, row, true);
            return held.checkpoint() != null && held.checkpoint().position().order().epoch() == held.epoch()
                    && held.checkpoint().position().order().seq() > 0;
        });
    }

    @Override public SrsChainState requestTables(String chain, Set<String> tables, WorkloadClaimFence fence) {
        requireName(chain); Set<String> captured = tables(tables);
        return changingChain(() -> transaction(session -> {
            prove(session, fence); Document row = requireRoot(session, chain); requireCapture(row, fence);
            requireCaptureRunning(row);
            SrsChainState held = state(session, row); var union = new TreeSet<>(held.requestedTables()); union.addAll(captured);
            if (union.equals(held.requestedTables())) return held;
            var replacement = new Document(row).append("requestedTables", new ArrayList<>(union));
            replace(session, row, replacement); return decode(replacement);
        }));
    }
    @Override public OptionalLong openEpoch(String chain, long expectedEpoch, WorkloadClaimFence fence) {
        requireName(chain);
        if (expectedEpoch < 0 || expectedEpoch >= Long.MAX_VALUE - 1) throw new IllegalArgumentException("invalid expected capture epoch");
        return changingChain(() -> transaction(session -> {
            prove(session, fence); Document row = requireRoot(session, chain); requireCapture(row, fence);
            requireCaptureRunning(row);
            SrsChainState held = state(session, row);
            if (held.epoch() == expectedEpoch + 1 && WorkloadClaimDocuments.readCapture(row.get("captureFence", Document.class)).equals(fence)) {
                return OptionalLong.of(held.epoch());
            }
            if (held.epoch() != expectedEpoch) return OptionalLong.empty();
            var replacement = new Document(row).append("epoch", expectedEpoch + 1).append("captureFence", WorkloadClaimDocuments.stored(fence))
                    .append("servingTables", List.of());
            replace(session, row, replacement); return OptionalLong.of(expectedEpoch + 1);
        }));
    }
    @Override public Optional<SrsChainState> openServingEpoch(String chain, long expectedEpoch, Set<String> tables, WorkloadClaimFence fence) {
        return openServingEpoch(chain, expectedEpoch, OptionalLong.empty(), tables, fence);
    }

    @Override public Optional<SrsChainState> openServingEpochForStartup(String chain, long expectedEpoch,
            long expectedConsumerRevision, Set<String> tables, WorkloadClaimFence fence) {
        if (expectedConsumerRevision < 0) throw new IllegalArgumentException("invalid expected consumer revision");
        return openServingEpoch(chain, expectedEpoch, OptionalLong.of(expectedConsumerRevision), tables, fence);
    }

    @Override public Optional<SrsChainState> rollbackUnpublishedExpansion(SrsChainState previous, SrsChainState attempted,
            WorkloadClaimFence fence) {
        String chain = previous.miningChainId();
        var added = new TreeSet<>(attempted.servingTables());
        added.removeAll(previous.servingTables());
        if (!chain.equals(attempted.miningChainId()) || !previous.captureId().equals(attempted.captureId())
                || attempted.epoch() != previous.epoch() + 1 || previous.checkpoint() == null || added.isEmpty()
                || !attempted.servingTables().containsAll(previous.servingTables())) return Optional.empty();
        return changingChain(() -> transaction(session -> {
            prove(session, fence);
            var row = requireRoot(session, chain);
            requireCurrent(row, attempted.epoch(), fence);
            var held = state(session, row);
            if (held.checkpointRevision() != previous.checkpointRevision() || !previous.checkpoint().equals(held.checkpoint())
                    || !Objects.equals(previous.resumeOverride(), held.resumeOverride()) || held.pendingFreshFull() != null
                    || !held.requestedTables().equals(attempted.requestedTables())
                    || !held.servingTables().equals(attempted.servingTables())) return Optional.empty();
            var models = new MongoSrsModelContexts(database, scope);
            if (added.stream().anyMatch(table -> models.head(row, table) != null)) return Optional.empty();
            var recovered = new Document(row).append("requestedTables", sorted(previous.requestedTables()))
                    .append("servingTables", sorted(previous.servingTables()));
            replace(session, row, recovered);
            return Optional.of(decode(recovered));
        }));
    }

    private Optional<SrsChainState> openServingEpoch(String chain, long expectedEpoch, OptionalLong expectedConsumerRevision,
            Set<String> tables, WorkloadClaimFence fence) {
        requireName(chain);
        if (expectedEpoch < 0 || expectedEpoch >= Long.MAX_VALUE - 1) throw new IllegalArgumentException("invalid expected capture epoch");
        Set<String> captured = tables(tables);
        return changingChain(() -> transaction(!expectedConsumerRevision.isPresent(), session -> {
            Document capturedRoot = expectedConsumerRevision.isPresent() ? startupRoot(session, chain) : null;
            prove(session, fence);
            Document row = capturedRoot == null ? requireRoot(session, chain) : capturedRoot;
            MongoSrsRecoveryControls.requireOrdinary(row);
            requireCapture(row, fence);
            requireCaptureRunning(row);
            var held = expectedConsumerRevision.isPresent() ? startupState(session, row, true) : state(session, row);
            if (expectedConsumerRevision.isPresent() && held.consumerRevision() != expectedConsumerRevision.getAsLong())
                return Optional.empty();
            var requested = new TreeSet<>(held.requestedTables());
            requested.addAll(captured);
            long epoch = expectedEpoch + 1;
            if (held.epoch() == epoch) {
                if (!WorkloadClaimDocuments.readCapture(row.get("captureFence", Document.class)).equals(fence)
                        || !held.requestedTables().equals(requested)) return Optional.empty();
                if (held.servingTables().equals(requested)) return Optional.of(held);
                if (!held.servingTables().isEmpty()) return Optional.empty();
            } else {
                if (held.epoch() != expectedEpoch) return Optional.empty();
                if (held.epoch() > 0 && held.checkpoint() == null
                        && (held.resumeOverride() == null || !held.servingTables().isEmpty()
                            || !new MongoSrsModelContexts(database, scope).heads(row).isEmpty())) throw unproven(chain);
            }
            var replacement = new Document(row).append("epoch", epoch).append("captureFence", WorkloadClaimDocuments.stored(fence))
                    .append("requestedTables", sorted(requested)).append("servingTables", sorted(requested));
            replace(session, row, replacement);
            return Optional.of(decode(replacement));
        }));
    }

    private Document startupRoot(ClientSession session, String chain) {
        var captured = SystemCollections.CACHE_IDENTITY.on(database).aggregate(session, List.of(
                new Document("$match", new Document("_id", "cluster")),
                new Document("$project", new Document("identity", "$$ROOT")),
                MongoCaptureStartupRows.lookup(SystemCollections.CACHE_SCHEMA_MIGRATIONS, "schema", "business"),
                MongoCaptureStartupRows.lookup(SystemCollections.SRS_CHAINS, RETAINED_CHAIN_FIELD, chain))).first();
        if (captured == null || !"cluster".equals(captured.get("identity", Document.class).get("_id"))
                || MongoCaptureStartupRows.ambiguous(captured, "schema", "business")
                || MongoCaptureStartupRows.ambiguous(captured, RETAINED_CHAIN_FIELD, chain)) {
            new MongoCacheBusinessIdentity(database, scope).requireReady(session);
            return null;
        }
        MongoCacheBusinessIdentity.requireObservedReady(captured.get("identity", Document.class),
                MongoCaptureStartupRows.get(captured, "schema"), scope);
        return MongoCaptureStartupRows.get(captured, RETAINED_CHAIN_FIELD);
    }

    @Override public boolean publishServingTables(String chain, long epoch, Set<String> tables, WorkloadClaimFence fence) {
        return publishServingTablesAndGet(chain, epoch, tables, fence).isPresent();
    }

    @Override public Optional<SrsChainState> publishServingTablesAndGet(String chain, long epoch, Set<String> tables, WorkloadClaimFence fence) {
        requireName(chain); Set<String> captured = tables(tables);
        return changingChain(() -> transaction(session -> {
            prove(session, fence); Document row = requireRoot(session, chain); requireCurrent(row, epoch, fence);
            SrsChainState held = state(session, row);
            if (!captured.containsAll(held.requestedTables())) return Optional.empty();
            if (!held.servingTables().isEmpty()) return held.servingTables().equals(captured) ? Optional.of(held) : Optional.empty();
            var replacement = new Document(row).append("servingTables", sorted(captured));
            replace(session, row, replacement);
            return Optional.of(decode(replacement));
        }));
    }
    private <T> T changingChain(java.util.function.Supplier<T> change) {
        appendLease.drop();controlLease.drop();
        try { return change.get(); }
        finally { appendLease.drop(); }
    }

    @Override public Optional<SrsChainState> checkpoint(String chain, long expectedRevision, SrsCaptureCheckpoint checkpoint, WorkloadClaimFence fence) {
        return checkpoint(chain, expectedRevision, checkpoint, fence, List.of());
    }

    @Override public Optional<SrsChainState> checkpointWithIndex(String chain, long expectedRevision,
            List<SrsCaptureCheckpoint> batches, WorkloadClaimFence fence) {
        var evidence = List.copyOf(batches);
        if (evidence.isEmpty()) throw unproven(chain);
        return checkpoint(chain, expectedRevision, evidence.getLast(), fence, evidence);
    }

    private Optional<SrsChainState> checkpoint(String chain, long expectedRevision, SrsCaptureCheckpoint checkpoint,
            WorkloadClaimFence fence, List<SrsCaptureCheckpoint> evidence) {
        requireName(chain); Objects.requireNonNull(checkpoint, "checkpoint");
        if (expectedRevision < 0 || expectedRevision == Long.MAX_VALUE) throw new IllegalArgumentException("invalid checkpoint revision");
        return transaction(session -> {
            prove(session, fence); Document row = requireRoot(session, chain);
            requireCurrent(row, checkpoint.position().order().epoch(), fence); SrsChainState held = state(session, row);
            if (held.checkpointRevision() == expectedRevision + 1 && checkpoint.equals(held.checkpoint())) {
                if (!evidence.isEmpty()) MongoSrsBatchCheckpointStore.verifyCommitted(database, session, held, evidence);
                return Optional.of(held);
            }
            if (held.checkpointRevision() != expectedRevision) return Optional.empty();
            if (checkpoint.equals(held.checkpoint())) return evidence.isEmpty() ? Optional.of(held) : Optional.empty();
            if (expectedRevision >= Long.MAX_VALUE - 1 || !held.servingTables().equals(checkpoint.tables().keySet())
                    || !held.servingTables().containsAll(held.requestedTables())) throw unproven(chain);
            if ((held.pendingFreshFull() != null || held.checkpoint() != null && held.checkpoint().positionEditsRestricted())
                    && !checkpoint.positionEditsRestricted()) throw unproven(chain);
            if (held.pendingFreshFull() != null) {
                if (checkpoint.position().order().seq() < 1
                        || !checkpoint.tables().keySet().equals(held.pendingFreshFull().models().keySet())) throw unproven(chain);
                for (var entry : checkpoint.tables().entrySet()) {
                    var baseline = models.requireReference(session, held.pendingFreshFull().models().get(entry.getKey())).model();
                    var actual = models.requireReference(session, entry.getValue().model()).model();
                    if (!baseline.table().equals(actual.table())) throw unproven(chain);
                }
            }
            if (held.checkpoint() != null) {
                if (checkpoint.position().order().compareTo(held.checkpoint().position().order()) <= 0) throw unproven(chain);
                for (var before : held.checkpoint().tables().entrySet()) {
                    SrsTableCheckpoint next = checkpoint.tables().get(before.getKey());
                    if (next == null || next.sequence() < before.getValue().sequence()) throw unproven(chain);
                }
            }
            validateCheckpoint(session, row, checkpoint, fence, true);
            var replacement = new Document(row).append("checkpointRevision", expectedRevision + 1)
                    .append("checkpoint", checkpointDocument(checkpoint)).append("checkpointAt", Date.from(Instant.now()));
            if (held.resumeOverride() != null && checkpoint.position().order().epoch() > held.resumeOverride().fromEpoch()) replacement.put("resumeOverride", null);
            replace(session, row, replacement);
            if (!evidence.isEmpty()) MongoSrsBatchCheckpointStore.publish(database, session, held, evidence,
                    replacement.getDate("checkpointAt").toInstant());
            return Optional.of(decode(replacement));
        });
    }

    private void validateCheckpoint(ClientSession session, Document root, SrsCaptureCheckpoint checkpoint,
                                    WorkloadClaimFence fence, boolean writing) {
        validateCheckpoint(session, root, checkpoint, fence, writing, false, null, null, false);
    }

    private void validateCheckpoint(ClientSession session, Document root, SrsCaptureCheckpoint checkpoint,
                                    WorkloadClaimFence fence, boolean writing, boolean businessChecked, MongoSrsReadFacts facts, Set<SrsModelKey> provedForPins, boolean batchReferences) {
        String chain = root.getString("_id");
        for (var at : checkpoint.tables().values()) {
            var key = at.model();
            if (!chain.equals(key.miningChainId()) || !scope.cacheIncarnation().equals(key.cacheIncarnation())
                    || key.captureEpoch() != checkpoint.position().order().epoch()) throw unproven(chain);
        }
        var keys = checkpoint.tables().values().stream().map(SrsTableCheckpoint::model).collect(java.util.stream.Collectors.toSet());
        Map<String, io.tapstate.spi.store.SrsLogBounds> collected = batchReferences ? new HashMap<>() : Map.of();
        var current = batchReferences ? models.currentReferences(session, root, keys, businessChecked, collected) : Optional.<Map<SrsModelKey, MongoSrsModelStore.ModelReference>>empty();
        if (current.isEmpty()) {
            if (batchReferences) collected.clear();
            current = models.currentReferences(session, root, keys, businessChecked, facts);
        }
        var boundsByRing = !collected.isEmpty() ? collected : current.isEmpty() ? Map.<String, io.tapstate.spi.store.SrsLogBounds>of()
                : log.boundsForProvenRings(session, current.orElseThrow().values().stream().map(reference -> reference.model().ringName())
                        .collect(java.util.stream.Collectors.toSet()), facts);
        for (var entry : checkpoint.tables().entrySet()) {
            var at = entry.getValue(); var key = at.model();
            var reference = current.isPresent() ? current.orElseThrow().get(key) : models.requireReference(session, key, facts);
            var range = reference.range(); String ring = reference.model().ringName();
            if ((writing && !fence.equals(reference.fence())) || at.sequence() < range.firstSequence() - 1
                    || (range.nextSequence() != null && at.sequence() >= range.nextSequence())) throw unproven(chain);
            var bounds = boundsByRing.get(ring);
            if (bounds == null) bounds = log.boundsInSession(session, ring, facts);
            if (at.sequence() > bounds.largestSequence()) throw unproven(chain);
            if (at.sequence() >= 0 && at.sequence() > bounds.trimmedThrough()) {
                var event = log.loadInSession(session, ring, at.sequence(), writing ? null : facts).orElseThrow(() -> unproven(chain));
                if (at.sequence() >= range.firstSequence() && (event.epoch() != key.captureEpoch() || event.schemaVer() != key.modelVersion()
                        || !reference.fence().equals(event.captureFence()))) throw unproven(chain);
            }
            // A pin requires a persisted bounds row, even when a checkpoint can use empty bounds.
            if (provedForPins != null && boundsByRing.containsKey(ring)) provedForPins.add(key);
        }
    }
    static String controlFingerprint(Document row){
        var logical=new Document(row);logical.remove("modelWriteFence");return CanonicalHash.ofText(logical.toJson());
    }
    boolean referencesProved(Document row,String fingerprint){
        return controlLease.enabled()&&controlProofs.matches(scope,row.getString("_id"),fingerprint);
    }
    record ReferenceCheck(long started,MongoSrsLease owner,MongoSrsLease.Lease before,long generation) { }
    ReferenceCheck beginReferences(){
        var owner=controlLease.fork();
        return new ReferenceCheck(System.nanoTime(),owner,owner.observe(),controlProofs.generation());
    }
    void rememberReferences(ClientSession session,Document row,String fingerprint,ReferenceCheck check){
        if(!controlLease.enabled())return;
        try{
            var fence=WorkloadClaimDocuments.readCapture(row.get("captureFence",Document.class));
            long remaining=MongoSrsLease.remainingMillis(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database),session,fence);
            rememberReferences(row, fingerprint, check, remaining);
        }catch(TapstateException expired){if(expired.code()!=IoError.WORKLOAD_CLAIM_FENCED)throw expired;}
    }
    private void rememberReferences(Document row, String fingerprint, ReferenceCheck check, long remainingMillis) {
        var lease = check.owner();
        var published = lease.proved(check.before(), check.started(), remainingMillis);
        controlProofs.remember(scope, row.getString("_id"), fingerprint, lease, published, check.generation());
    }

    void invalidateControlProofs(){controlProofs.clear();}
    SrsChainState readState(ClientSession session,Document row,boolean businessChecked){
        if (!controlLease.enabled()) return startupState(session, row, businessChecked);
        var decoded=decode(row);String fingerprint=controlFingerprint(row);
        if(referencesProved(row,fingerprint)){
            if(!businessChecked)new MongoCacheBusinessIdentity(database,scope).requireReady(session);
            return decoded;
        }
        var check=beginReferences();var state=startupState(session,row,businessChecked);
        rememberReferences(session,row,fingerprint,check);return state;
    }
    Document readRoot(ClientSession session,String chain){
        var row=root(session,chain);if(row==null&&hasRetainedFacts(session,chain))throw unproven(chain);return row;
    }

    SrsChainState state(ClientSession session, Document row) {
        return state(session, row, false);
    }

    SrsChainState state(ClientSession session, Document row, boolean businessChecked) {
        return state(session, row, businessChecked, new MongoSrsReadFacts(session, database, scope, row, businessChecked));
    }

    SrsChainState startupState(ClientSession session, Document row, boolean businessChecked) {
        return startupState(session, row, new MongoSrsReadFacts(session, database, scope, row, businessChecked), businessChecked);
    }

    SrsChainState startupState(ClientSession session, Document row, MongoSrsReadFacts facts) {
        return startupState(session, row, facts, true);
    }

    private SrsChainState startupState(ClientSession session, Document row, MongoSrsReadFacts facts, boolean businessChecked) {
        var control = decode(row);
        facts.prefetchStartupCheckpoint(row, control.checkpoint());
        return state(session, row, businessChecked, facts);
    }

    SrsChainState state(ClientSession session, Document row, boolean businessChecked, MongoSrsReadFacts facts) {
        return state(session, row, businessChecked, facts, null, false);
    }

    record ReclaimState(SrsChainState state, Set<SrsModelKey> checkpointModels) {}

    ReclaimState stateForReclaim(ClientSession session, Document row, boolean batchReferences) {
        var models = new HashSet<SrsModelKey>();
        var state = state(session, row, true, new MongoSrsReadFacts(session, database, scope, row, true), models, batchReferences);
        return new ReclaimState(state, Set.copyOf(models));
    }

    private SrsChainState state(ClientSession session, Document row, boolean businessChecked, MongoSrsReadFacts facts, Set<SrsModelKey> provedForPins, boolean batchReferences) {
        SrsChainState state = decode(row);
        validateReferences(session, row, state, businessChecked, facts, provedForPins, batchReferences);
        return state;
    }

    private void validateReferences(ClientSession session, Document row, SrsChainState state, boolean businessChecked,
            MongoSrsReadFacts facts, Set<SrsModelKey> provedForPins, boolean batchReferences) {
        if (state.checkpoint() != null)
            validateCheckpoint(session, row, state.checkpoint(), null, false, businessChecked, facts, provedForPins, batchReferences);
        if (state.pendingFreshFull() != null)
            models.requireSnapshotReferences(session, Set.copyOf(state.pendingFreshFull().models().values()), facts);
    }
    private Document root(ClientSession session, String chain) {
        return SystemCollections.SRS_CHAINS.on(database).find(session, new Document("_id", chain)).first();
    }
    Document requireRoot(ClientSession session, String chain) {
        Document row = root(session, chain); if (row == null) throw unproven(chain);
        MongoSrsRecoveryControls.requireOrdinary(row); return row;
    }
    boolean hasRetainedFacts(ClientSession session, String chain) {
        for (var table : List.of(SystemCollections.SRS_MODELS, SystemCollections.SRS_MODEL_CONTEXTS, SystemCollections.SRS_CONSUMERS, SystemCollections.CACHE_SRS_CONSUMER_OFFSETS)) {
            if (table.on(database).find(session, new Document(RETAINED_CHAIN_PATH, chain)).limit(1).first() != null) return true;
        }
        return false;
    }
    void prove(ClientSession session, WorkloadClaimFence fence) {
        Objects.requireNonNull(fence, "originalCaptureFence");
        if (fence.key().type() != WorkloadClaimType.CAPTURE || !scope.clusterId().equals(fence.key().clusterId())
                || WorkloadClaimDocuments.proveCapture(session, SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database), fence,
                new Document("$inc", new Document("fencedChainWrites", 1L))).getMatchedCount() != 1) throw fenced();
    }
    void requireCapture(Document row, WorkloadClaimFence fence) {
        decode(row);
        if (!fence.key().resourceId().equals(row.get("captureId"))) throw fenced();
    }
    private void requireCurrent(Document row, long epoch, WorkloadClaimFence fence) {
        requireCapture(row, fence);
        requireCaptureRunning(row);
        if (!Long.valueOf(epoch).equals(row.get("epoch")) || !fence.equals(WorkloadClaimDocuments.readCapture(row.get("captureFence", Document.class)))) throw fenced();
    }

    Document reserveRetentionRevision(ClientSession session, String chain, long revision, WorkloadClaimFence fence) {
        var current = SystemCollections.SRS_CHAINS.on(database).findOneAndUpdate(session,
                new Document("_id", chain).append("cacheIncarnation", scope.cacheIncarnation())
                        .append("captureId", fence.key().resourceId()).append(RETENTION_POLICY + ".revision", revision)
                        .append("modelWriteFence", new Document("$gte", 0L).append("$lt", Long.MAX_VALUE - 1)),
                new Document("$inc", new Document("modelWriteFence", 1L)));
        if (current == null) return null;
        MongoSrsRecoveryControls.requireOrdinary(current);
        if (readRetentionPolicy(current).isEmpty()) throw unproven(chain);
        var authority = trimAuthority(current);
        if (authority == null) authority = WorkloadClaimDocuments.readCapture(current.get("captureFence", Document.class));
        if (!fence.equals(authority)) throw fenced();
        return current;
    }
    /** A pin takes the chain write fence early and validates this exact preimage before commit. */
    Document reserveSnapshotPin(ClientSession session, String chain) {
        var available = new Document("$type", "long").append("$gte", 0L).append("$lt", Long.MAX_VALUE - 1);
        return SystemCollections.SRS_CHAINS.on(database).findOneAndUpdate(session,
                new Document("_id", chain).append("cacheIncarnation", scope.cacheIncarnation()).append("modelWriteFence", available),
                new Document("$inc", new Document("modelWriteFence", 1L)));
    }

    void replace(ClientSession session, Document expected, Document replacement) {
        long revision = expected.getLong("modelWriteFence");
        if (revision >= Long.MAX_VALUE - 1) throw unproven(expected.getString("_id"));
        replacement.put("modelWriteFence", revision + 1);
        if (SystemCollections.SRS_CHAINS.on(database).replaceOne(session, new Document("_id", expected.get("_id"))
                .append("epoch", expected.get("epoch")).append("modelWriteFence", revision), replacement).getMatchedCount() != 1) throw unproven(expected.getString("_id"));
    }
    private SrsChainState decode(Document row) { return decode(row, scope, new MongoSrsModelContexts(database, scope)); }
    static SrsChainState decode(Document row, CacheBusinessScope scope, MongoSrsModelContexts contexts) {
        var result=controlState(row,scope,contexts);
        MongoSrsRecoveryControls.requireOrdinary(row);return result;
    }
    /** Typed control parsing does not validate or authorize a checkpoint's model/event payloads. */
    static SrsChainState controlState(Document row, CacheBusinessScope scope, MongoSrsModelContexts contexts) {
        return decodeOriginalControl(MongoSrsRecoveryControls.originalControlRoot(row),scope,contexts);
    }
    private static SrsChainState decodeOriginalControl(Document row, CacheBusinessScope scope, MongoSrsModelContexts contexts) {
        try {
            var keys = new HashSet<>(row.keySet());
            keys.remove(RETENTION_POLICY);
            if (!keys.equals(Set.of("_id", "formatVersion", "cacheIncarnation", "captureId", "captureFence", "retention", "epoch",
                    "requestedTables", "servingTables", "modelContextHeads", "modelWriteFence", "checkpointRevision", "checkpoint", "checkpointAt", "consumerCount", "consumerRevision", "resumeOverride"))
                    || !Integer.valueOf(1).equals(row.get("formatVersion")) || !scope.cacheIncarnation().equals(row.get("cacheIncarnation"))
                    || !(row.get("epoch") instanceof Long epoch) || !(row.get("checkpointRevision") instanceof Long revision)
                    || !(row.get("consumerCount") instanceof Long consumerCount) || !(row.get("consumerRevision") instanceof Long consumerRevision)
                    || !(row.get("modelWriteFence") instanceof Long write) || write < 0 || write == Long.MAX_VALUE
                    || (row.get("retention") != null && !(row.get("retention") instanceof String))) throw unreadable();
            readRetentionPolicy(row);
            var fence = WorkloadClaimDocuments.readCapture(row.get("captureFence", Document.class));
            if (!scope.clusterId().equals(fence.key().clusterId()) || !fence.key().resourceId().equals(row.get("captureId"))) throw unreadable();
            var heads = contexts.heads(row);
            if (epoch == 0 && (!heads.isEmpty() || !tableSet(row.get("servingTables")).isEmpty())) throw unreadable();
            SrsCaptureCheckpoint checkpoint = row.get("checkpoint") == null ? null : checkpointFrom(row.get("checkpoint", Document.class));
            if (row.get("checkpointAt") != null && !(row.get("checkpointAt") instanceof Date)) throw unreadable();
            var request = MongoSrsSourceRequests.read(row.get("resumeOverride"));
            if (request.full() != null) {
                var target = request.full().origin().targetScope();
                if (!scope.equals(new CacheBusinessScope(target.clusterId(), target.bindingVersion(), target.cacheIncarnation())))
                    throw unreadable();
            }
            return new SrsChainState(row.getString("_id"), row.getString("captureId"), row.getString("retention"), epoch,
                    tableSet(row.get("requestedTables")), tableSet(row.get("servingTables")), revision, checkpoint,
                    row.getDate("checkpointAt") == null ? null : row.getDate("checkpointAt").toInstant(), consumerCount, consumerRevision,
                    request.request(), request.full());
        } catch (IllegalArgumentException | NullPointerException | ClassCastException invalid) { throw unreadable(); }
    }
    private static Document checkpointDocument(SrsCaptureCheckpoint checkpoint) {
        var order = checkpoint.position().order(); var positions = new ArrayList<Document>();
        for (String table : sorted(checkpoint.tables().keySet())) {
            var at = checkpoint.tables().get(table);
            positions.add(new Document("table", table).append("model", MongoSrsModelStore.key(at.model())).append("sequence", at.sequence()));
        }
        Document row = new Document("epoch", order.epoch()).append("sequence", order.seq()).append("token", checkpoint.position().token()).append("tables", positions);
        if (checkpoint.positionEditsRestricted()) row.append("positionEditsRestricted", true);
        return row.append("contentHash", CanonicalHash.ofText(row.toJson()));
    }
    private static SrsCaptureCheckpoint checkpointFrom(Document row) {
        boolean restricted = row.containsKey("positionEditsRestricted");
        if (!(restricted ? row.keySet().equals(Set.of("epoch", "sequence", "token", "tables", "contentHash", "positionEditsRestricted"))
                && Boolean.TRUE.equals(row.get("positionEditsRestricted"))
                : row.keySet().equals(Set.of("epoch", "sequence", "token", "tables", "contentHash"))) || !(row.get("epoch") instanceof Long epoch)
                || !(row.get("sequence") instanceof Long sequence) || !(row.get("token") instanceof String token)
                || !(row.get("tables") instanceof List<?> entries)) throw unreadable();
        var positions = new LinkedHashMap<String, SrsTableCheckpoint>();
        for (Object value : entries) {
            if (!(value instanceof Document entry) || !entry.keySet().equals(Set.of("table", "model", "sequence"))
                    || !(entry.get("table") instanceof String table) || !(entry.get("sequence") instanceof Long at)) throw unreadable();
            var position = new SrsTableCheckpoint(MongoSrsModelStore.readKey(entry.get("model", Document.class)), at);
            if (positions.put(table, position) != null) throw unreadable();
        }
        var result = new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(epoch, sequence), token), positions, restricted);
        if (!checkpointDocument(result).equals(row)) throw unreadable();
        return result;
    }
    private static Set<String> tableSet(Object value) {
        if (!(value instanceof List<?> entries)) throw unreadable();
        var tables = new TreeSet<String>();
        for (Object entry : entries) if (!(entry instanceof String table) || table.isBlank() || !tables.add(table)) throw unreadable();
        if (!new ArrayList<>(tables).equals(entries)) throw unreadable();
        return Collections.unmodifiableSet(tables);
    }
    private static Set<String> tables(Set<String> tables) {
        Set<String> captured = Set.copyOf(Objects.requireNonNull(tables, "tables"));
        if (captured.isEmpty() || captured.stream().anyMatch(String::isBlank)) throw new IllegalArgumentException("a capture requires nonblank tables");
        return captured;
    }
    private static List<String> sorted(Set<String> tables) { return new ArrayList<>(new TreeSet<>(tables)); }
    private static void requireName(String chain) { if (chain == null || chain.isBlank()) throw new IllegalArgumentException("blank mining chain"); }
    private <T> T transaction(Function<ClientSession, T> action) {
        return transaction(true, action);
    }
    private <T> T transaction(boolean validateBusiness, Function<ClientSession, T> action) {
        return MongoStructureFailureScope.inspectOnFailure(client, () -> StoreIo.call(() -> {
            try {
                requireActive.run();
                try (var session = client.startSession()) {
                    return session.withTransaction(() -> {
                        MongoStructureFailureScope.beginCallback();
                        requireActive.run(); requireStructure.run(); requireActive.run();
                        if (validateBusiness) new MongoCacheBusinessIdentity(database, scope).requireReady(session);
                        T result = action.apply(session); requireActive.run(); return result;
                    }, TRANSACTION);
                }
            } catch (RuntimeException failure) { controlLease.drop(); controlProofs.clear(); MongoStructureProof.invalidate(requireStructure); requireActive.run(); throw failure; }
        }));
    }
    private static TapstateException unproven(String chain) { return new TapstateException(IoError.SRS_CHECKPOINT_UNPROVEN, Map.of(RETAINED_CHAIN_FIELD, chain), null); }
    private static TapstateException unreadable() { return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "srs-chain", "field", "chain-control"), null); }
    private static TapstateException fenced() { return new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null); }
}
