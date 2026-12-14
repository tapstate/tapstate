package io.tapstate.adapters.mongostore;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.CacheAuthScope;
import io.tapstate.spi.store.CachePreparation;
import io.tapstate.spi.store.ClusterHistoryResetInventory;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.StorageRecoveryCommands.Extent;
import io.tapstate.spi.store.StorageRecoveryCommands.Phase;
import io.tapstate.spi.store.StorageRecoveryCommands.Plan;
import org.bson.Document;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;

import static io.tapstate.adapters.mongostore.SystemCollections.STORAGE_RECOVERY;

/** The bounded CONFIG record for one confirmed reset and the latest replacement result. */
final class MongoClusterHistoryResetControl {
    static final String FIELD = "clusterHistoryReset";
    private static final String ROOT_PHASE = "phase";

    enum Step {
        PLANNED, CONFIRMED, RETIRED, PAYLOAD_SEALED, AUTH_ALLOCATED, COMPLETE;

        Phase phase() {
            return switch (this) {
                case PLANNED -> Phase.PLANNED;
                case CONFIRMED -> Phase.CONFIRMED;
                case COMPLETE -> Phase.COMPLETE;
                default -> Phase.RUNNING;
            };
        }

        boolean confirmed() {
            return this != PLANNED && this != COMPLETE;
        }

        boolean retired() { return ordinal() >= RETIRED.ordinal(); }
        boolean sealed() { return ordinal() >= PAYLOAD_SEALED.ordinal(); }
        boolean allocated() { return ordinal() >= AUTH_ALLOCATED.ordinal(); }
    }

    record State(Plan plan, Step step, CachePreparation original, Long retiredRevision, Long sealedRevision,
            CachePreparation target, long ledgerRevision) {
        State {
            if (plan.manifest().selection().extent() != Extent.CLUSTER_HISTORY_RESET || plan.phase() != step.phase()
                    || !plan.originalScope().equals(original.authScope())
                    || (step.retired() ? !Long.valueOf(0).equals(retiredRevision) : retiredRevision != null)
                    || (step.sealed() ? sealedRevision == null || sealedRevision <= 0 : sealedRevision != null)
                    || step.allocated() != (target != null) || ledgerRevision <= 0 || ledgerRevision == Long.MAX_VALUE) throw unreadable();
            if (target != null) {
                var oldScope = original.authScope();
                var next = target.authScope();
                if (!plan.operationId().equals(target.operationId()) || !oldScope.clusterId().equals(next.clusterId())
                        || oldScope.bindingVersion() != next.bindingVersion() || oldScope.mode() != next.mode()
                        || next.authGeneration() != oldScope.authGeneration() + 1
                        || next.cacheIncarnation().equals(oldScope.cacheIncarnation())) throw unreadable();
            }
        }

        State advance(Step to, Long retired, Long sealed, CachePreparation replacement) {
            return new State(new Plan(plan.operationId(), plan.previousOperationId(), plan.originalScope(),
                    plan.manifest(), plan.planHash(), plan.controlRevision(), to.phase()), to, original,
                    retired, sealed, replacement, ledgerRevision + 1);
        }
    }

    private MongoClusterHistoryResetControl() { }

    static Optional<State> read(Document root) {
        if (!root.containsKey(FIELD)) return Optional.empty();
        try {
            if (!(root.get(FIELD) instanceof Document annex)
                    || !annex.keySet().equals(Set.of("formatVersion", "plan", "inventory", "step", "originalPreparation",
                            "retiredRevision", "sealedRevision", "targetPreparation"))
                    || !Integer.valueOf(1).equals(annex.get("formatVersion"))) throw unreadable();
            var inventory = decodeInventory(annex.get("inventory", Document.class));
            var state = new State(MongoStorageRecoveryCommands.decodePlan(root, annex.get("plan", Document.class), inventory),
                    Step.valueOf(annex.getString("step")), preparation(annex.get("originalPreparation", Document.class)),
                    annex.getLong("retiredRevision"), annex.getLong("sealedRevision"),
                    annex.get("targetPreparation") == null ? null : preparation(annex.get("targetPreparation", Document.class)),
                    root.getLong("revision"));
            if (!encode(state).equals(annex)) throw unreadable();
            return Optional.of(state);
        } catch (IllegalArgumentException | NullPointerException | ClassCastException invalid) {
            throw unreadable();
        }
    }

    static void requireScope(Document root, State state, CachePreparation current) {
        var original = state.original();
        var target = state.target();
        if (target == null) {
            if (!original.equals(current) || MongoStorageRecoveryStore.AUTH_PREPARING.equals(root.get(ROOT_PHASE)))
                throw unreadable();
        } else if (state.step() != Step.COMPLETE || current.authScope().authGeneration() == target.authScope().authGeneration()) {
            var required = state.step() == Step.COMPLETE ? MongoStorageRecoveryStore.AUTH_READY : MongoStorageRecoveryStore.AUTH_PREPARING;
            if (!target.equals(current) || !required.equals(root.get(ROOT_PHASE))) throw unreadable();
        } else if (current.authScope().authGeneration() < target.authScope().authGeneration()
                || !current.authScope().clusterId().equals(target.authScope().clusterId())
                || current.authScope().bindingVersion() != target.authScope().bindingVersion()
                || current.authScope().mode() != target.authScope().mode()
                || current.authScope().cacheIncarnation().equals(target.authScope().cacheIncarnation())) {
            throw unreadable();
        }
    }

    static Optional<Plan> activePlan(Document root) {
        return read(root).filter(state -> state.step().confirmed()).map(State::plan);
    }

    static void requireOrdinaryMutation(Document root) {
        if (read(root).filter(state -> state.step().confirmed()).isPresent()) throw refused();
    }

    static void save(ClientSession session, MongoDatabase database, Document root, State state) {
        long revision = root.getLong("revision");
        if (revision >= Long.MAX_VALUE - 1 || state.ledgerRevision() != revision + 1) throw refused();
        var values = new Document(FIELD, encode(state)).append("revision", revision + 1);
        if (state.step() == Step.AUTH_ALLOCATED) {
            var target = state.target();
            values.append(ROOT_PHASE, MongoStorageRecoveryStore.AUTH_PREPARING).append("recoveryId", target.operationId())
                    .append("authGeneration", target.authScope().authGeneration()).append("cacheIncarnation", target.authScope().cacheIncarnation());
        } else if (state.step() == Step.COMPLETE) {
            values.append(ROOT_PHASE, MongoStorageRecoveryStore.AUTH_READY);
        }
        var updated = new Document(root);
        updated.putAll(values);
        MongoSharedSrsRecoveryFacts.requireSize(updated);
        var filter = new Document("_id", "cluster").append("clusterId", root.get("clusterId"))
                .append("bindingVersion", root.get("bindingVersion")).append("revision", revision)
                .append(ROOT_PHASE, root.get(ROOT_PHASE)).append("recoveryId", root.get("recoveryId"))
                .append("authGeneration", root.get("authGeneration")).append("cacheIncarnation", root.get("cacheIncarnation"))
                .append(FIELD, root.containsKey(FIELD) ? root.get(FIELD) : new Document("$exists", false))
                .append("pendingRecovery", root.containsKey("pendingRecovery") ? root.get("pendingRecovery") : new Document("$exists", false));
        if (STORAGE_RECOVERY.on(database).updateOne(session, filter, new Document("$set", values)).getMatchedCount() != 1) throw refused();
    }

    private static Document encode(State state) {
        return new Document("formatVersion", 1).append("plan", MongoStorageRecoveryCommands.encode(state.plan()))
                .append("inventory", encodeInventory(state.plan().manifest().historyReset()))
                .append("step", state.step().name()).append("originalPreparation", encodePreparation(state.original()))
                .append("retiredRevision", state.retiredRevision()).append("sealedRevision", state.sealedRevision())
                .append("targetPreparation", state.target() == null ? null : encodePreparation(state.target()));
    }

    static Document encodeInventory(ClusterHistoryResetInventory inventory) {
        return new Document("namespaces", new Document(inventory.namespaces()))
                .append("missingResources", new ArrayList<>(inventory.missingResources().stream().sorted().toList()))
                .append("fingerprint", inventory.fingerprint());
    }

    private static ClusterHistoryResetInventory decodeInventory(Document inventory) {
        if (inventory == null || !inventory.keySet().equals(Set.of("namespaces", "missingResources", "fingerprint")))
            throw unreadable();
        var namespaces = new TreeMap<String, List<String>>();
        var encoded = inventory.get("namespaces", Document.class);
        for (var entry : encoded.entrySet()) {
            var collections = stringList(entry.getValue());
            namespaces.put(entry.getKey(), collections);
        }
        var missing = Set.copyOf(stringList(inventory.get("missingResources")));
        return new ClusterHistoryResetInventory(namespaces, missing, inventory.getString("fingerprint"));
    }

    private static List<String> stringList(Object encoded) {
        if (!(encoded instanceof List<?> values) || values.stream().anyMatch(value -> !(value instanceof String)))
            throw unreadable();
        return values.stream().map(String.class::cast).toList();
    }

    private static Document encodePreparation(CachePreparation preparation) {
        var scope = preparation.authScope();
        return new Document("operationId", preparation.operationId()).append("clusterId", scope.clusterId())
                .append("bindingVersion", scope.bindingVersion()).append("mode", scope.mode().name())
                .append("cacheIncarnation", scope.cacheIncarnation()).append("authGeneration", scope.authGeneration());
    }

    private static CachePreparation preparation(Document row) {
        if (row == null || !row.keySet().equals(Set.of("operationId", "clusterId", "bindingVersion", "mode", "cacheIncarnation",
                "authGeneration"))) throw unreadable();
        String incarnation = row.getString("cacheIncarnation");
        if (!UUID.fromString(incarnation).toString().equals(incarnation)) throw unreadable();
        return new CachePreparation(row.getString("operationId"), new CacheAuthScope(row.getString("clusterId"),
                row.getLong("bindingVersion"), io.tapstate.spi.store.StorageBinding.Mode.valueOf(row.getString("mode")),
                incarnation, row.getLong("authGeneration")));
    }

    private static TapstateException refused() { return new TapstateException(IoError.CACHE_BUSINESS_FENCED, Map.of(), null); }
    private static TapstateException unreadable() {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "storage-recovery", "field", FIELD), null);
    }
}
