package io.tapstate.adapters.mongostore;

import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.CacheAuthScope;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.CachePreparation;
import io.tapstate.spi.store.ClusterHistoryResetInventory;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.OperatorDatabaseBinding;
import io.tapstate.spi.store.PipelinePreparation;
import io.tapstate.spi.store.StorageBinding;
import org.bson.Document;
import org.bson.types.Binary;

import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Function;

import static io.tapstate.adapters.mongostore.SystemCollections.CACHE_CLUSTER_CAPACITY_OCCUPANCY;
import static io.tapstate.adapters.mongostore.SystemCollections.CACHE_CLUSTER_EXECUTION_PROFILES;
import static io.tapstate.adapters.mongostore.SystemCollections.CACHE_CLUSTER_NODE_REGISTRY;
import static io.tapstate.adapters.mongostore.SystemCollections.CACHE_CLUSTER_RECOVERY_QUEUE;
import static io.tapstate.adapters.mongostore.SystemCollections.CACHE_IDENTITY;
import static io.tapstate.adapters.mongostore.SystemCollections.CACHE_SCHEMA_MIGRATIONS;

/** The original primary identity serializes confirmed clearing, sealing, and replacement of the whole group. */
final class MongoCacheHistoryReset {
    private static final String RESET = "historyReset";
    private static final String RESULT = "historyResetResult";
    private static final String CLEARING = "CLEARING";
    private static final String SEALED = "SEALED";
    private static final int DELETE_BATCH = 100;
    private static final Duration INSPECTION_BUDGET = Duration.ofSeconds(45);
    private static final TransactionOptions SNAPSHOT = transactionOptions(ReadConcern.SNAPSHOT);
    private static final TransactionOptions PREPARATION = transactionOptions(ReadConcern.LOCAL);
    private static final Document PRIMARY = new Document("_id", "cluster");
    private static final Document OPERATOR = new Document("_id", "operator");
    private final MongoClient client;
    private final MongoDatabase database;
    private final Duration retention;
    private final String targetFingerprint;
    private final OperatorDatabaseBinding databases;
    private final Runnable active;

    MongoCacheHistoryReset(MongoClient client, MongoDatabase database, Duration retention, String targetFingerprint,
            OperatorDatabaseBinding databases, Runnable active) {
        this.client = client;
        this.database = database;
        this.retention = retention;
        this.targetFingerprint = targetFingerprint;
        this.databases = databases;
        this.active = active;
    }

    ClusterHistoryResetInventory inspect(CachePreparation source, List<PipelinePreparation> pipelines) {
        var facts = transaction(session -> inspectFacts(session, source, pipelines), SNAPSHOT);
        var descriptors = tables(source.authScope(), facts.validation());
        var namespaceDescriptions = new TreeMap<String, List<Document>>();
        namespaceDescriptions.put(database.getName(), catalog(database, descriptors, required(source.authScope(), facts.validation())));
        for (String name : facts.operators()) {
            var target = operatorDatabase(name);
            var operatorTables = MongoCacheOperatorDatabases.TABLES;
            namespaceDescriptions.put(name, catalog(target, operatorTables, operatorTables));
        }
        var names = new TreeMap<String, List<String>>();
        namespaceDescriptions.forEach((name, descriptions) -> names.put(name,
                descriptions.stream().map(row -> row.getString("name")).toList()));
        active.run();
        var missing = missingHistory(facts, names.get(database.getName()));
        if (missing.isEmpty()) throw refused();
        return new ClusterHistoryResetInventory(names, missing, fingerprint(source.authScope(), namespaceDescriptions));
    }

    long retire(CachePreparation source, String operation, ClusterHistoryResetInventory inventory,
                List<PipelinePreparation> pipelines) {
        active.run();
        var retained = StoreIo.call(() -> identities().find(PRIMARY).first());
        if (!matches(source.authScope(), retained)) {
            if (transaction(session -> replacedSeal(session, source, operation, inventory), SNAPSHOT) > 0) return 0;
            throw refused();
        }
        if (retained.containsKey(RESET)) {
            return transaction(session -> {
                var row = identities().find(session, PRIMARY).first();
                var marker = requiredOld(row, source, operation, inventory);
                requireOperators(session, source.businessScope(), marker, inventory);
                return 0L;
            }, SNAPSHOT);
        }
        if (!inspect(source, pipelines).equals(inventory)) throw refused();
        var marker = marker(source.authScope(), operation, inventory.fingerprint(), CLEARING, 0);
        return transaction(session -> {
            var row = identities().find(session, PRIMARY).first();
            if (matches(source.authScope(), row) && row.containsKey(RESET)) {
                var saved = requiredOld(row, source, operation, inventory);
                requireOperators(session, source.businessScope(), saved, inventory);
                return 0L;
            }
            var facts = inspectFacts(session, source, pipelines);
            if (!missingHistory(facts, inventory.namespaces().get(database.getName())).equals(inventory.missingResources())
                    || !facts.operators().equals(operatorNames(inventory))) throw refused();
            new MongoCacheBusinessIdentity(database, source.businessScope()).retire(session, operation);
            row = identities().find(session, PRIMARY).first();
            long admission = revision(row, "claimAdmissionFence");
            long auth = revision(row, "authWriteFence");
            var changes = new Document("$set", new Document("authPhase", "RESETTING").append(RESET, marker))
                    .append("$inc", new Document("authWriteFence", 1L).append("claimAdmissionFence", 1L));
            var expected = authScope(source.authScope()).append("_id", "cluster").append("authPhase", "READY")
                    .append("businessPhase", "RETIRED").append("businessRetirementId", operation)
                    .append("authWriteFence", auth).append("claimAdmissionFence", admission)
                    .append(RESET, new Document("$exists", false));
            matched(identities().updateOne(session, expected, changes).getMatchedCount());
            for (String name : facts.operators()) {
                var target = operatorDatabase(name);
                var original = operatorIdentity(target, source.businessScope());
                matched(CACHE_IDENTITY.on(target).updateOne(session, original,
                        new Document("$set", new Document(RESET, operatorMarker(marker)))).getMatchedCount());
            }
            return 0L;
        }, SNAPSHOT);
    }

    long seal(CachePreparation source, String operation, ClusterHistoryResetInventory inventory) {
        long alreadySealed = transaction(session -> {
            long completed = replacedSeal(session, source, operation, inventory);
            return completed > 0 ? completed : sealedRevision(session, source, operation, inventory);
        }, SNAPSHOT);
        if (alreadySealed > 0) return alreadySealed;
        requireCatalog(source.authScope(), inventory);
        for (var owned : inventory.namespaces().entrySet()) {
            var target = client.getDatabase(owned.getKey());
            for (String name : owned.getValue()) {
                if (control(name)) continue;
                var table = payload(target, name);
                while (clearBatch(source, operation, inventory, target, table)) {
                    active.run();
                }
            }
        }
        requireCatalog(source.authScope(), inventory);
        for (;;) {
            var before = readOld(source, operation, inventory);
            if (SEALED.equals(before.get("phase"))) {
                return transaction(session -> sealedRevision(session, source, operation, inventory), SNAPSHOT);
            }
            long sealed = transaction(session -> {
                var current = requiredOld(identities().find(session, PRIMARY).first(), source, operation, inventory);
                if (!before.equals(current)) return 0L;
                requireOperators(session, source.businessScope(), current, inventory);
                requireEmpty(session, inventory, source.authScope().mode(), true);
                long next = revision(current, "clearRevision") + 1;
                var sealedMarker = marker(source.authScope(), operation, inventory.fingerprint(), SEALED, next);
                matched(identities().updateOne(session, oldFilter(source, current),
                        new Document("$set", new Document(RESET, sealedMarker))).getMatchedCount());
                for (String name : operatorNames(inventory)) {
                    var target = operatorDatabase(name);
                    matched(CACHE_IDENTITY.on(target).updateOne(session, operatorIdentity(target, source.businessScope())
                                    .append(RESET, operatorMarker(current)),
                            new Document("$set", new Document(RESET, operatorMarker(sealedMarker)))).getMatchedCount());
                }
                return next;
            }, SNAPSHOT);
            if (sealed > 0) return sealed;
        }
    }

    CachePreparation replace(CachePreparation source, CachePreparation target, String operation,
            ClusterHistoryResetInventory inventory, long sealedRevision) {
        if (!successor(source.authScope(), target.authScope()) || !operation.equals(target.operationId()) || sealedRevision <= 0)
            throw refused();
        var replacement = receipt(source.authScope(), target.authScope(), operation, inventory.fingerprint(), sealedRevision);
        if (transaction(session -> replacementObserved(session, target, replacement, inventory), SNAPSHOT)) return target;
        requireCatalog(source.authScope(), inventory);
        return transaction(session -> {
            if (replacementObserved(session, target, replacement, inventory)) return target;
            var old = requiredOld(identities().find(session, PRIMARY).first(), source, operation, inventory);
            if (!SEALED.equals(old.get("phase")) || !Long.valueOf(sealedRevision).equals(old.get("clearRevision"))) throw refused();
            requireOperators(session, source.businessScope(), old, inventory);
            requireEmpty(session, inventory, source.authScope().mode(), true);
            var cluster = authScope(target.authScope()).append("_id", "cluster").append("layoutId", MongoConfigurationDomain.LAYOUT)
                    .append("authPhase", "READY").append("authPreparationId", operation).append("authWriteFence", 0L)
                    .append("businessPhase", "ABSENT").append(RESULT, replacement);
            matched(identities().replaceOne(session, oldFilter(source, old), cluster).getMatchedCount());
            var schemas = CACHE_SCHEMA_MIGRATIONS.on(database);
            matched(schemas.updateOne(session, schema("auth", MongoCacheIdentity.AUTH_VERSION, source.operationId()),
                    new Document("$set", new Document("operationId", operation))).getMatchedCount());
            matched(schemas.deleteOne(session, new Document("_id", "business").append("installedVersion",
                    MongoCacheClusterRecoveryPreparation.VERSION).append("phase", "READY")).getDeletedCount());
            for (String name : operatorNames(inventory)) {
                var extra = operatorDatabase(name);
                String oldPreparation = MongoCacheOperatorDatabases.requireSchema(session, extra);
                matched(CACHE_IDENTITY.on(extra).replaceOne(session, operatorIdentity(extra, source.businessScope())
                        .append(RESET, operatorMarker(old)), operatorIdentity(extra, target.businessScope())).getMatchedCount());
                matched(CACHE_SCHEMA_MIGRATIONS.on(extra).updateOne(session, schema("operator", 1, oldPreparation),
                        new Document("$set", new Document("operationId", operation))).getMatchedCount());
            }
            if (!replacementObserved(session, target, replacement, inventory)) throw refused();
            return target;
        }, SNAPSHOT);
    }

    boolean hasReplacement(CachePreparation target, String operation, ClusterHistoryResetInventory inventory) {
        return hasReplacement(target, operation, inventory, true);
    }

    private boolean hasReplacement(CachePreparation target, String operation, ClusterHistoryResetInventory inventory,
                                   boolean authOnly) {
        return transaction(session -> {
            var row = identities().find(session, PRIMARY).first();
            if (!matches(target.authScope(), row) || !row.containsKey(RESULT)) return false;
            var retained = requireReceipt(row, target.authScope(), operation);
            if (!inventory.fingerprint().equals(retained.get("inventoryHash"))) throw refused();
            if (authOnly && (!"ABSENT".equals(row.get("businessPhase")) || row.containsKey("businessPreparationId")
                    || CACHE_SCHEMA_MIGRATIONS.on(database).find(session, new Document("_id", "business")).first() != null))
                return false;
            return replacementObserved(session, target, retained, inventory);
        }, SNAPSHOT);
    }

    void prepareBusiness(CachePreparation business, String operation, ClusterHistoryResetInventory inventory,
            long configRevision, String validationOperation) {
        if (!hasReplacement(new CachePreparation(operation, business.authScope()), operation, inventory, false)) throw refused();
        var businessScope = business.businessScope();
        var expectedMarker = MongoCacheClusterRecoveryPreparation.resetMarker(businessScope, operation, configRevision);
        if (transaction(session -> businessObserved(session, business, expectedMarker, validationOperation), SNAPSHOT)) return;
        var authTarget = new CachePreparation(operation, business.authScope());
        var held = transaction(session -> requireReceipt(identities().find(session, PRIMARY).first(),
                authTarget.authScope(), operation), SNAPSHOT);
        requireCatalog(readScope(held.get("sourceScope", Document.class)), inventory);
        transaction(session -> {
            if (businessObserved(session, business, expectedMarker, validationOperation)) return null;
            var original = identities().find(session, PRIMARY).first();
            if (!replacementObserved(session, authTarget, held, inventory)
                    || !"ABSENT".equals(original.get("businessPhase"))
                    || original.containsKey("businessPreparationId")
                    || CACHE_SCHEMA_MIGRATIONS.on(database).find(session, new Document("_id", "business")).first() != null)
                throw refused();
            var retained = inventory.namespaces().get(database.getName());
            if ((validationOperation != null) != retained.contains(SystemCollections.VALIDATION_RUNS.collectionName())) throw refused();
            requireEmpty(session, inventory, business.authScope().mode(), false);
            auth(authTarget.authScope()).fence(session);
            matched(identities().updateOne(session, authScope(authTarget.authScope()).append("_id", "cluster")
                            .append("businessPhase", "ABSENT").append(RESULT, held),
                    new Document("$set", new Document("businessPhase", MongoCacheBusinessPreparation.CREATING)
                            .append("businessPreparationId", business.operationId()))).getMatchedCount());
            new MongoCacheMetadataStructure(database, retention).prepareMissingHistoryInTransaction(session, Set.copyOf(retained), active);
            MongoCacheClusterMembershipStore.prepareInitial(session, database, businessScope, business.operationId());
            SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database).insertOne(session,
                    MongoCacheBusinessIdentity.claimNamespaceRecord(businessScope, business.operationId()));
            new MongoCacheClusterHistory(database).seedCluster(session, businessScope, business.operationId());
            var schema = schema("business", MongoCacheClusterRecoveryPreparation.VERSION, business.operationId())
                    .append(MongoCacheClusterRecoveryPreparation.MARKER, expectedMarker);
            if (validationOperation != null)
                schema.append("validation", MongoValidationSchema.marker(validationOperation, "READY", 0, businessScope));
            CACHE_SCHEMA_MIGRATIONS.on(database).insertOne(session, schema);
            matched(identities().updateOne(session, authScope(authTarget.authScope()).append("_id", "cluster")
                            .append("businessPhase", MongoCacheBusinessPreparation.CREATING)
                            .append("businessPreparationId", business.operationId()).append(RESULT, held),
                    new Document("$set", new Document("businessPhase", "READY")
                            .append("claimAdmissionFence", 0L)
                            .append(MongoCacheBusinessIdentity.CLAIM_NAMESPACE_PROOF_VERSION,
                                    MongoCacheBusinessIdentity.CLAIM_NAMESPACE_PROOF_V1))).getMatchedCount());
            return null;
        }, PREPARATION);
        new MongoCacheMetadataStructure(database, retention).verifyClusterHistory();
    }

    private boolean businessObserved(ClientSession session, CachePreparation business, Document marker, String validationOperation) {
        var row = identities().find(session, PRIMARY).first();
        if (!matches(business.authScope(), row) || !"READY".equals(row.get("businessPhase"))) return false;
        var schema = CACHE_SCHEMA_MIGRATIONS.on(database).find(session, new Document("_id", "business")).first();
        MongoCacheBusinessIdentity.requireObservedAdmission(row, schema, business.businessScope());
        if (!business.operationId().equals(row.get("businessPreparationId"))
                || !marker.equals(schema.get(MongoCacheClusterRecoveryPreparation.MARKER))
                || validationOperation == null && schema.containsKey("validation")
                || validationOperation != null && !MongoValidationSchema.marker(validationOperation, "READY", 0, business.businessScope())
                        .equals(schema.get("validation"))) throw refused();
        new MongoCacheClusterHistory(database).requireCluster(session, business.businessScope(), business.operationId());
        return true;
    }

    private boolean clearBatch(CachePreparation source, String operation, ClusterHistoryResetInventory inventory,
            MongoDatabase target, MongoCollection<Document> table) {
        var observed = readOld(source, operation, inventory);
        if (SEALED.equals(observed.get("phase"))) return false;
        return transaction(session -> {
            var retained = requiredOld(identities().find(session, PRIMARY).first(), source, operation, inventory);
            if (!observed.equals(retained)) return true;
            if (!database.getName().equals(target.getName())) requireOperator(session, source.businessScope(), target, retained);
            var ids = table.find(session).projection(new Document("_id", 1)).limit(DELETE_BATCH).into(new ArrayList<>())
                    .stream().map(row -> row.get("_id")).toList();
            if (ids.isEmpty()) return false;
            long next = revision(retained, "clearRevision") + 1;
            matched(identities().updateOne(session, oldFilter(source, retained),
                    new Document("$set", new Document(RESET + ".clearRevision", next))).getMatchedCount());
            if (table.deleteMany(session, new Document("_id", new Document("$in", ids))).getDeletedCount() != ids.size())
                throw refused();
            return true;
        }, SNAPSHOT);
    }

    private Document readOld(CachePreparation source, String operation, ClusterHistoryResetInventory inventory) {
        active.run();
        return StoreIo.call(() -> requiredOld(identities().find(PRIMARY).first(), source, operation, inventory));
    }

    private long sealedRevision(ClientSession session, CachePreparation source, String operation, ClusterHistoryResetInventory inventory) {
        var marker = requiredOld(identities().find(session, PRIMARY).first(), source, operation, inventory);
        requireOperators(session, source.businessScope(), marker, inventory);
        return SEALED.equals(marker.get("phase")) ? marker.getLong("clearRevision") : 0L;
    }

    private long replacedSeal(ClientSession session, CachePreparation source, String operation, ClusterHistoryResetInventory inventory) {
        var row = identities().find(session, PRIMARY).first();
        if (matches(source.authScope(), row) || row == null || !(row.get(RESULT) instanceof Document held)
                || !operation.equals(held.get("operationId")) || !authScope(source.authScope()).equals(held.get("sourceScope"))
                || !inventory.fingerprint().equals(held.get("inventoryHash"))
                || !(held.get("targetScope") instanceof Document target)) return 0;
        var successor = new CachePreparation(operation, readScope(target));
        if (!replacementObserved(session, successor, held, inventory)) throw refused();
        return held.getLong("sealedRevision");
    }

    private void requireEmpty(ClientSession session, ClusterHistoryResetInventory inventory, StorageBinding.Mode mode, boolean authPayload) {
        var authTables = authTables(mode);
        for (var owned : inventory.namespaces().entrySet()) {
            var target = client.getDatabase(owned.getKey());
            for (String name : owned.getValue()) {
                if (control(name) || !authPayload && authTables.stream().anyMatch(table -> table.collectionName().equals(name))) continue;
                if (payload(target, name).find(session).projection(new Document("_id", 1)).limit(1).first() != null) throw refused();
            }
        }
    }

    private record Facts(boolean validation, Set<String> operators, Set<String> missing) {}

    private static Set<String> missingHistory(Facts facts, List<String> primaryNamespaces) {
        if (primaryNamespaces == null) throw refused();
        var missing = new TreeSet<>(facts.missing());
        for (var table : MongoCacheClusterHistory.TABLES)
            if (!primaryNamespaces.contains(table.collectionName())) missing.add(table.collectionName());
        return missing;
    }

    private Facts inspectFacts(ClientSession session, CachePreparation source, List<PipelinePreparation> pipelines) {
        auth(source.authScope()).requireReady(session);
        var row = identities().find(session, PRIMARY).first();
        var schemas = CACHE_SCHEMA_MIGRATIONS.on(database);
        var version = schemas.find(session, new Document("_id", "business")).first();
        if (!source.operationId().equals(row.get("authPreparationId")) || row.containsKey(RESET)
                || identities().countDocuments(session) != 1 || schemas.countDocuments(session) != 2
                || !MongoCacheClusterRecoveryPreparation.published(version)) throw refused();
        var business = source.businessScope();
        MongoCacheBusinessIdentity.requireObservedAdmission(row, version, business);
        var missing = new TreeSet<String>();
        var history = new MongoCacheClusterHistory(database);
        var preparation = row.getString("businessPreparationId");
        var clusterFilter = new Document("_id", business.clusterId());
        if (CACHE_CLUSTER_EXECUTION_PROFILES.on(database).find(session, clusterFilter).first() == null)
            missing.add(CACHE_CLUSTER_EXECUTION_PROFILES.collectionName());
        else history.profile(session, business, preparation);
        if (history.registryMissingForReset(session, business, preparation))
            missing.add(CACHE_CLUSTER_NODE_REGISTRY.collectionName());
        for (PipelinePreparation pipeline : pipelines) {
            if (!MongoCacheClusterRecoveryPreparation.prepared(session, database, business, pipeline)) continue;
            var operators = MongoOperatorInventory.require(session, database, pipeline.scope());
            if (!pipeline.preparationId().equals(operators.get("preparationId"))) throw refused();
            history.addMissingPipelineHistory(session, pipeline, missing);
        }
        var extra = MongoOperatorInventory.registeredDatabases(session, database, business);
        for (String name : extra) {
            var target = operatorDatabase(name);
            String operation = MongoCacheOperatorDatabases.requireOwner(session, target, operatorBinding(business));
            if (!MongoOperatorInventory.databaseHistory(session, database, business, name).filter(operation::equals).isPresent())
                throw refused();
        }
        return new Facts(version.containsKey("validation"), extra, missing);
    }

    private List<Document> catalog(MongoDatabase target, List<SystemCollections> allowed, List<SystemCollections> required) {
        var budget = new MongoReadBudget(INSPECTION_BUDGET);
        var entries = StoreIo.call(() -> MongoCollectionMetadata.inventory(budget.database(target)));
        var names = new TreeMap<String, Document>();
        for (var entry : entries) {
            if (!(entry.get("name") instanceof String name) || !"collection".equals(entry.get("type"))
                    || allowed.stream().noneMatch(table -> table.physicalNames().contains(name))
                    || !(entry.get("options") instanceof Document options) || !options.isEmpty()
                    || !(entry.get("info") instanceof Document info)
                    || names.putIfAbsent(name, new Document("name", name).append("uuid", collectionUuid(info))) != null)
                throw refused();
        }
        var differences = MongoStructureInspection.inspect(target, MongoStructureInspection.namespaces(allowed, required, retention),
                budget, entries);
        // Clearing an owned collection uses its _id index. The optional range index serves replay reads.
        if (differences.stream().anyMatch(difference -> !MongoCacheMetadataStructure.missingSrsRangeIndex(difference)))
            throw refused();
        if (allowed.contains(SystemCollections.CACHE_CONNECTOR_ARTIFACTS)) {
            var bucket = SystemCollections.CACHE_CONNECTOR_ARTIFACTS.physicalNames();
            if (names.containsKey(bucket.getFirst()) != names.containsKey(bucket.getLast())) throw refused();
        }
        if (allowed.contains(SystemCollections.CACHE_PIPELINE_NODE_MINUTES)
                && names.containsKey(SystemCollections.CACHE_PIPELINE_NODE_MINUTES.collectionName())
                        != names.containsKey(SystemCollections.CACHE_PIPELINE_EXECUTION_GRAPHS.collectionName()))
            throw refused();
        return List.copyOf(names.values());
    }

    private static String collectionUuid(Document info) {
        if (info.get("uuid") instanceof java.util.UUID uuid) return uuid.toString().replace("-", "");
        if (info.get("uuid") instanceof Binary binary && binary.getType() == 4 && binary.getData().length == 16)
            return HexFormat.of().formatHex(binary.getData());
        throw refused();
    }

    private void requireCatalog(CacheAuthScope source, ClusterHistoryResetInventory inventory) {
        var held = new TreeMap<String, List<Document>>();
        for (var owned : inventory.namespaces().entrySet()) {
            var target = client.getDatabase(owned.getKey());
            List<SystemCollections> allowed;
            List<SystemCollections> required;
            if (target.getName().equals(database.getName())) {
                boolean validation = owned.getValue().contains(SystemCollections.VALIDATION_RUNS.collectionName());
                allowed = tables(source, validation);
                required = required(source, validation);
            } else {
                operatorDatabase(owned.getKey());
                allowed = MongoCacheOperatorDatabases.TABLES;
                required = allowed;
            }
            var actual = catalog(target, allowed, required);
            if (!actual.stream().map(row -> row.getString("name")).toList().equals(owned.getValue())) throw refused();
            held.put(owned.getKey(), actual);
        }
        if (!held.containsKey(database.getName()) || !inventory.fingerprint().equals(fingerprint(source, held))) throw refused();
        active.run();
    }

    private String fingerprint(CacheAuthScope scope, Map<String, List<Document>> catalog) {
        var details = new Document();
        catalog.forEach(details::put);
        return CanonicalHash.ofText(new Document("binding", targetFingerprint).append("source", authScope(scope))
                .append("primary", database.getName()).append("catalog", details).toJson());
    }

    private static List<SystemCollections> required(CacheAuthScope scope, boolean validation) {
        var tables = EnumSet.copyOf(MongoCacheMetadataStructure.BUSINESS_TABLES);
        tables.addAll(authTables(scope.mode()));
        tables.add(CACHE_IDENTITY);
        tables.add(CACHE_SCHEMA_MIGRATIONS);
        if (validation) tables.add(SystemCollections.VALIDATION_RUNS);
        return List.copyOf(tables);
    }

    private static List<SystemCollections> tables(CacheAuthScope scope, boolean validation) {
        var tables = EnumSet.copyOf(required(scope, validation));
        tables.addAll(MongoCacheClusterHistory.TABLES);
        tables.addAll(MongoCacheMetadataStructure.NODE_METRICS_TABLES);
        tables.add(SystemCollections.SRS_CDC_CAPABILITIES);
        tables.add(SystemCollections.CACHE_CAPTURE_CANCELLATION_RECEIPTS);
        tables.add(SystemCollections.CACHE_PIPELINE_RUN_PROGRESS);
        tables.add(SystemCollections.CACHE_CONNECTOR_ARTIFACT_HOLDINGS);
        tables.add(SystemCollections.CACHE_CONNECTOR_ARTIFACTS);
        tables.add(SystemCollections.SRS_REPLICA_CONTROL);
        tables.addAll(MongoCacheMetadataStructure.SRS_LOG_MANAGEMENT_TABLES);
        tables.addAll(MongoCacheMetadataStructure.NEST_LOAD_TABLES);
        tables.addAll(MongoCacheMetadataStructure.JOIN_RESULTS);
        return List.copyOf(tables);
    }

    private static List<SystemCollections> authTables(StorageBinding.Mode mode) {
        return mode == StorageBinding.Mode.OP ? List.of(SystemCollections.OP_SESSIONS)
                : List.of(SystemCollections.CLOUD_SESSIONS, SystemCollections.CLOUD_REVOCATIONS);
    }

    private boolean replacementObserved(ClientSession session, CachePreparation target, Document expected, ClusterHistoryResetInventory inventory) {
        var row = identities().find(session, PRIMARY).first();
        if (!matches(target.authScope(), row)) return false;
        if (!expected.equals(requireReceipt(row, target.authScope(), target.operationId()))) throw refused();
        auth(target.authScope()).requireReady(session);
        for (String name : operatorNames(inventory)) {
            var database = operatorDatabase(name);
            if (!target.operationId().equals(MongoCacheOperatorDatabases.requireOwner(session, database, operatorBinding(target.businessScope()))))
                throw refused();
        }
        return true;
    }

    private void requireOperators(ClientSession session, CacheBusinessScope original, Document marker, ClusterHistoryResetInventory inventory) {
        for (String name : operatorNames(inventory)) requireOperator(session, original, operatorDatabase(name), marker);
    }

    private void requireOperator(ClientSession session, CacheBusinessScope original, MongoDatabase target, Document marker) {
        var identities = CACHE_IDENTITY.on(target);
        if (!operatorIdentity(target, original).append(RESET, operatorMarker(marker)).equals(identities.find(session, OPERATOR).first())
                || identities.countDocuments(session) != 1) throw refused();
        MongoCacheOperatorDatabases.requireSchema(session, target);
    }

    private Document operatorIdentity(MongoDatabase target, CacheBusinessScope scope) {
        return MongoCacheOperatorDatabases.identity(target, operatorBinding(scope));
    }

    private OperatorDatabaseBinding operatorBinding(CacheBusinessScope scope) {
        if (databases == null) throw refused();
        return new OperatorDatabaseBinding(scope, databases.cacheDatabase(), databases.configurationDatabase(), databases.masterDatabase());
    }

    private MongoDatabase operatorDatabase(String name) {
        if (databases == null) throw refused();
        MongoStorePort.requireOperatorStateDatabase(name, database.getName());
        MongoStorePort.requireOperatorStateDatabase(name, databases.configurationDatabase());
        MongoStorePort.requireOperatorStateDatabase(name, databases.masterDatabase());
        MongoStorePort.requireOperatorStateDatabase(name, "admin");
        return client.getDatabase(name);
    }

    private Set<String> operatorNames(ClusterHistoryResetInventory inventory) {
        var names = new TreeSet<>(inventory.namespaces().keySet());
        if (!names.remove(database.getName())) throw refused();
        return names;
    }

    private static MongoCollection<Document> payload(MongoDatabase target, String name) {
        for (var table : SystemCollections.values()) {
            if (table.database() != SystemCollections.Database.CACHE || !table.physicalNames().contains(name)) continue;
            if (name.equals(table.indexTarget())) return table.indexTargetOn(target);
            return table.chunksOn(target);
        }
        throw refused();
    }

    private static boolean control(String name) {
        return CACHE_IDENTITY.collectionName().equals(name) || CACHE_SCHEMA_MIGRATIONS.collectionName().equals(name);
    }

    static void requireBusinessReceipt(Document row, CacheBusinessScope scope, String operation) {
        if (row.containsKey(RESET) || !(row.get(RESULT) instanceof Document held)
                || !(held.get("targetScope") instanceof Document target)
                || !(held.get("sourceScope") instanceof Document source)
                || !(held.get("inventoryHash") instanceof String fingerprint) || !fingerprint.matches("[0-9a-f]{64}")
                || !(held.get("sealedRevision") instanceof Long revision) || revision <= 0) throw refused();
        var auth = readScope(target);
        var original = readScope(source);
        if (!scope.equals(new CachePreparation(operation, auth).businessScope()) || !successor(original, auth)
                || !receipt(original, auth, operation, fingerprint, revision).equals(held)) throw refused();
    }

    private static Document requireReceipt(Document row, CacheAuthScope target, String operation) {
        if (!matches(target, row) || row.containsKey(RESET) || !(row.get(RESULT) instanceof Document held)
                || !(held.get("sourceScope") instanceof Document source)
                || !(held.get("inventoryHash") instanceof String fingerprint) || !fingerprint.matches("[0-9a-f]{64}")
                || !(held.get("sealedRevision") instanceof Long revision) || revision <= 0) throw refused();
        var original = readScope(source);
        if (!successor(original, target) || !receipt(original, target, operation, fingerprint, revision).equals(held)) throw refused();
        return held;
    }

    private static Document requiredOld(Document row, CachePreparation source, String operation, ClusterHistoryResetInventory inventory) {
        if (!matches(source.authScope(), row) || !"RESETTING".equals(row.get("authPhase"))
                || !source.operationId().equals(row.get("authPreparationId")) || !"RETIRED".equals(row.get("businessPhase"))
                || !operation.equals(row.get("businessRetirementId")) || !(row.get(RESET) instanceof Document held)
                || !(held.get("phase") instanceof String phase) || !Set.of(CLEARING, SEALED).contains(phase)
                || !(held.get("clearRevision") instanceof Long revision) || revision < 0
                || SEALED.equals(phase) && revision == 0
                || !marker(source.authScope(), operation, inventory.fingerprint(), phase, revision).equals(held)) throw refused();
        return held;
    }

    private static Document oldFilter(CachePreparation source, Document marker) {
        return authScope(source.authScope()).append("_id", "cluster")
                .append("authPhase", "RESETTING").append("authPreparationId", source.operationId())
                .append("businessPhase", "RETIRED").append(RESET, marker);
    }

    private static Document marker(CacheAuthScope original, String operation, String fingerprint, String phase, long revision) {
        return new Document("operationId", operation).append("sourceScope", authScope(original))
                .append("inventoryHash", fingerprint).append("phase", phase).append("clearRevision", revision);
    }

    private static Document operatorMarker(Document marker) {
        var subset = new Document(marker);
        subset.remove("clearRevision");
        return subset;
    }

    private static Document receipt(CacheAuthScope source, CacheAuthScope target, String operation, String fingerprint, long sealedRevision) {
        return new Document("operationId", operation).append("sourceScope", authScope(source)).append("targetScope", authScope(target))
                .append("inventoryHash", fingerprint).append("sealedRevision", sealedRevision);
    }

    private static Document authScope(CacheAuthScope scope) {
        return new Document("clusterId", scope.clusterId()).append("bindingVersion", scope.bindingVersion())
                .append("mode", scope.mode().name()).append("cacheIncarnation", scope.cacheIncarnation())
                .append("authGeneration", scope.authGeneration());
    }

    private static Document authScopeFromIdentity(Document row) {
        return new Document("clusterId", row.get("clusterId")).append("bindingVersion", row.get("bindingVersion"))
                .append("mode", row.get("mode")).append("cacheIncarnation", row.get("cacheIncarnation"))
                .append("authGeneration", row.get("authGeneration"));
    }

    private static CacheAuthScope readScope(Document scope) {
        try {
            var decoded = new CacheAuthScope(scope.getString("clusterId"), scope.getLong("bindingVersion"),
                    StorageBinding.Mode.valueOf(scope.getString("mode")), scope.getString("cacheIncarnation"), scope.getLong("authGeneration"));
            if (!authScope(decoded).equals(scope)) throw refused();
            return decoded;
        } catch (IllegalArgumentException | NullPointerException | ClassCastException invalid) {
            throw refused();
        }
    }

    private static boolean matches(CacheAuthScope scope, Document row) {
        return row != null && authScope(scope).equals(authScopeFromIdentity(row));
    }

    private static boolean successor(CacheAuthScope source, CacheAuthScope target) {
        return source.clusterId().equals(target.clusterId()) && source.bindingVersion() == target.bindingVersion()
                && source.mode() == target.mode() && source.authGeneration() < Long.MAX_VALUE - 1
                && source.authGeneration() + 1 == target.authGeneration() && !source.cacheIncarnation().equals(target.cacheIncarnation());
    }

    private static Document schema(String identity, int version, String operation) {
        return new Document("_id", identity).append("installedVersion", version).append("epoch", 1L)
                .append("operationId", operation).append("phase", "READY");
    }

    private static long revision(Document row, String field) {
        if (!(row.get(field) instanceof Long revision) || revision < 0 || revision >= Long.MAX_VALUE - 1) throw refused();
        return revision;
    }

    private MongoCollection<Document> identities() { return CACHE_IDENTITY.on(database); }
    private MongoCacheIdentity auth(CacheAuthScope scope) { return new MongoCacheIdentity(client, database, scope); }

    private <T> T transaction(Function<ClientSession, T> action, TransactionOptions options) {
        return StoreIo.call(() -> {
            try (var session = client.startSession()) {
                return session.withTransaction(() -> {
                    active.run();
                    T result = action.apply(session);
                    active.run();
                    return result;
                }, options);
            }
        });
    }

    private static TransactionOptions transactionOptions(ReadConcern concern) {
        return TransactionOptions.builder().readConcern(concern).writeConcern(WriteConcern.MAJORITY.withJournal(true)).build();
    }

    private static void matched(long matched) { if (matched != 1) throw refused(); }

    private static TapstateException refused() {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "cluster-history-reset", "field", "cache-inventory"), null);
    }
}
