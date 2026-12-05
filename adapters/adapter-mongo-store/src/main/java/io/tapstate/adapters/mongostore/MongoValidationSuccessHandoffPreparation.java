package io.tapstate.adapters.mongostore;

import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoDatabase;
import io.tapstate.spi.store.CachePreparation;
import org.bson.Document;

import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

final class MongoValidationSuccessHandoffPreparation {
    static final String FIELD = "successHandoff";
    private static final int VERSION = 1;
    private static final String READY = "READY";
    private static final String PREPARING = "PREPARING";
    private static final Document SCHEMA_ID = new Document("_id", "config");
    private static final SystemCollections TABLE = SystemCollections.VALIDATION_SUCCESS_HANDOFFS;

    private final MongoConnection connection;
    private final MongoDatabase database;
    private final String cluster;
    private final MongoReadBudget budget;

    MongoValidationSuccessHandoffPreparation(MongoConnection connection, String cluster, MongoReadBudget budget) {
        this.connection = connection;
        this.database = connection.database();
        this.cluster = cluster;
        this.budget = budget;
    }

    static void validateMarker(Document validation) {
        if (!(validation.get(FIELD) instanceof Document marker)
                || !marker.keySet().equals(Set.of("formatVersion", "operationId", "phase"))
                || !Integer.valueOf(VERSION).equals(marker.get("formatVersion"))
                || !(marker.get("operationId") instanceof String operation)
                || !validOperation(operation)
                || !(marker.get("phase") instanceof String phase) || !Set.of(PREPARING, READY).contains(phase))
            throw MongoValidationSchema.unreadable(FIELD);
    }

    static boolean ready(Document validation) {
        return validation.get(FIELD) instanceof Document marker && READY.equals(marker.get("phase"));
    }

    static void requireAvailable(Document validation) {
        if (validation.containsKey(FIELD) && !ready(validation)) throw MongoValidationSchema.refused();
    }

    static MongoConfigurationDomain.ValidationSuccessHandoffStatus inspect(MongoConnectionSettings settings, String cluster) {
        try (var connection = MongoConnection.forConfiguration(settings)) {
            connection.verifyConnectivity();
            var budget = new MongoReadBudget(settings.serverSelectionTimeout());
            return new MongoValidationSuccessHandoffPreparation(connection, cluster, budget).inspect();
        }
    }

    static MongoConfigurationDomain.ValidationSuccessHandoffStatus prepare(
            MongoConnectionSettings settings, String cluster, UUID operation) {
        Objects.requireNonNull(operation, "operation");
        try (var connection = MongoConnection.forConfiguration(settings)) {
            connection.verifyConnectivity();
            var budget = new MongoReadBudget(settings.serverSelectionTimeout());
            var preparation = new MongoValidationSuccessHandoffPreparation(connection, cluster, budget);
            var before = preparation.inspect();
            if (before.operationId() != null && !before.operationId().equals(operation))
                throw MongoValidationSchema.refused();
            if (before.ready()) return before;

            // Process isolation and drainage are prerequisites of the offline maintenance entry.
            // CACHE checks establish the original stopped scope, not external process isolation.
            var bindings = MongoConfigurationDomain.maintenanceBindings(connection, cluster);
            var original = bindings.cachePreparation().orElseThrow(MongoValidationSchema::refused);
            var binding = bindings.load().orElseThrow(MongoValidationSchema::refused);
            try (var cache = MongoCacheDomain.connect(binding.cache(), settings.serverSelectionTimeout(), "validation-handoff-maintenance")) {
                cache.requireRecoveryTarget(binding);
                cache.verifyValidationSuccessHandoffDrain(original, budget);
            }
            preparation.begin(bindings, original, operation);
            preparation.finish(bindings, original, operation);
            var after = preparation.inspect();
            if (!after.ready() || !operation.equals(after.operationId())) throw MongoValidationSchema.refused();
            return after;
        }
    }

    private MongoConfigurationDomain.ValidationSuccessHandoffStatus inspect() {
        var status = budget.transaction(connection.client(), session -> {
            var schema = configuration(session);
            var marker = validation(schema).get(FIELD, Document.class);
            if (marker == null) return new MongoConfigurationDomain.ValidationSuccessHandoffStatus(null, false);
            boolean ready = READY.equals(marker.get("phase"));
            if (ready) new MongoValidationSuccessHandoffStore(database, cluster).requireQuota(session);
            return new MongoConfigurationDomain.ValidationSuccessHandoffStatus(UUID.fromString(marker.getString("operationId")), ready);
        });
        var selected = List.of(TABLE);
        var namespaces = MongoStructureInspection.namespaces(selected, selected, MongoRateHistoryStore.DEFAULT_RETENTION);
        var differences = MongoStructureInspection.inspect(database, namespaces, budget);
        boolean absent = differences.size() == 1
                && differences.getFirst().problem() == MongoStructureInspection.Problem.COLLECTION_MISSING;
        if (status.ready() ? !differences.isEmpty() : !absent) throw MongoValidationSchema.unreadable(FIELD);
        return status;
    }

    private void begin(MongoStorageBindingStore bindings, CachePreparation original, UUID operation) {
        budget.transaction(connection.client(), session -> {
            var schema = configuration(session);
            var validation = validation(schema);
            requireBinding(session, bindings, original, validation);
            var existing = validation.get(FIELD, Document.class);
            if (existing != null) {
                requireOperation(existing, operation);
                return null;
            }
            requireDrained(session);
            publish(session, schema, marker(operation, PREPARING));
            return null;
        });
    }

    private void finish(MongoStorageBindingStore bindings, CachePreparation original, UUID operation) {
        StoreIo.run(() -> {
            try (var session = connection.client().startSession()) {
                session.withTransaction(() -> {
                    var schema = configuration(session);
                    var validation = validation(schema);
                    var existing = validation.get(FIELD, Document.class);
                    requireOperation(existing, operation);
                    if (ready(validation)) return null;
                    requireBinding(session, bindings, original, validation);
                    requireDrained(session);
                    publish(session, schema, marker(operation, READY));
                    // A foreign namespace cannot be adopted. Mongo rolls back DDL and the READY marker together.
                    MongoValidationSchema.create(session, database, List.of(TABLE));
                    new MongoValidationSuccessHandoffStore(database, cluster).initialize(session);
                    return null;
                }, TransactionOptions.builder().readConcern(ReadConcern.LOCAL)
                        .writeConcern(WriteConcern.MAJORITY.withJournal(true))
                        .timeout(budget.operationMillis(), TimeUnit.MILLISECONDS).build());
            }
        });
    }

    private Document configuration(ClientSession session) {
        var identity = SystemCollections.CONFIG_CLUSTER_IDENTITY.on(database)
                .find(session, new Document("_id", "cluster")).first();
        if (identity == null || !cluster.equals(identity.get("clusterId"))
                || !MongoConfigurationDomain.LAYOUT.equals(identity.get("layoutId"))) throw MongoValidationSchema.refused();
        return SystemCollections.SCHEMA_MIGRATIONS.on(database).find(session, SCHEMA_ID).first();
    }

    private Document validation(Document schema) {
        var marker = MongoValidationSchema.configurationMarker(schema);
        if (!cluster.equals(MongoValidationSchema.scope(marker).clusterId()) || !READY.equals(marker.get("phase"))
                || !Integer.valueOf(2).equals(marker.get("formatVersion"))
                || !READY.equals(marker.get("scheduledAdmission", Document.class).get("phase")))
            throw MongoValidationSchema.refused();
        return marker;
    }

    private void requireBinding(ClientSession session, MongoStorageBindingStore bindings,
            CachePreparation original, Document validation) {
        if (!original.businessScope().equals(MongoValidationSchema.scope(validation))
                || bindings.cachePreparationForTransaction(session).filter(original::equals).isEmpty())
            throw MongoValidationSchema.refused();
    }

    private void requireDrained(ClientSession session) {
        var filter = new Document("_id.clusterId", cluster).append("$or", List.of(
                unsettled("modes.full.permission"), unsettled("modes.incremental.permission")));
        if (SystemCollections.VALIDATION_TASKS.on(database).find(session, filter)
                .projection(new Document("_id", 1)).first() != null) throw MongoValidationSchema.refused();
    }

    private static Document unsettled(String path) {
        return new Document(path, new Document("$exists", true))
                .append(path + ".phase", new Document("$ne", "CLOSED"));
    }

    private void publish(ClientSession session, Document schema, Document next) {
        var update = new Document("$set", new Document("validation." + FIELD, next));
        if (SystemCollections.SCHEMA_MIGRATIONS.on(database).updateOne(session, schema, update).getMatchedCount() != 1)
            throw MongoValidationSchema.refused();
    }

    private static Document marker(UUID operation, String phase) {
        return new Document("formatVersion", VERSION).append("operationId", operation.toString()).append("phase", phase);
    }

    private static void requireOperation(Document marker, UUID operation) {
        if (marker == null || !operation.toString().equals(marker.get("operationId")))
            throw MongoValidationSchema.refused();
    }

    private static boolean validOperation(String value) {
        try { return UUID.fromString(value).toString().equals(value); }
        catch (IllegalArgumentException invalid) { return false; }
    }
}
