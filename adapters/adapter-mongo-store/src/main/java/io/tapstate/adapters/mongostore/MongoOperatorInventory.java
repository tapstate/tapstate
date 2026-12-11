package io.tapstate.adapters.mongostore;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.OperatorPlacement;
import io.tapstate.spi.store.PipelineIntentScope;
import org.bson.Document;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/** Exact operator locations and first-shape facts retained separately from state and shape payloads. */
final class MongoOperatorInventory {
    private static final String PREPARATION_ID = "preparationId";
    private static final String SHAPES = "shapes";
    private static final String PLACEMENTS = "placements";
    private static final String RETIREMENT = "retirement";
    private static final String DATABASE_FIELD = "database";
    private static final String OPERATION_ID = "operationId";
    private static final String STEP_ID = "stepId";
    private static final Set<String> FIELDS = Set.of("_id", "formatVersion", PREPARATION_ID, "revision", "databases", SHAPES, PLACEMENTS);
    private MongoOperatorInventory() {}

    /** Only the original checkpoint seed transaction may allocate a missing inventory root. */
    static void prepareInitial(ClientSession session, MongoDatabase database, PipelineIntentScope scope, String preparationId) {
        if (!session.hasActiveTransaction()) throw new IllegalStateException("operator inventory birth requires its checkpoint transaction");
        if (!UUID.fromString(preparationId).toString().equals(preparationId)) throw new IllegalArgumentException("invalid preparation identity");
        var table = SystemCollections.CACHE_OPERATOR_CLEANUP.on(database);
        if (table.find(session, new Document("_id", MongoPipelinePreparationFacts.scope(scope))).first() != null) throw MongoCachePipelinePreparations.rebuild(scope);
        insertInitial(session, database, scope, preparationId);
    }

    /** The caller's current seed transaction has already checked that this exact root is absent. */
    static void insertInitial(ClientSession session, MongoDatabase database, PipelineIntentScope scope, String preparationId) {
        if (!session.hasActiveTransaction() || !UUID.fromString(preparationId).toString().equals(preparationId))
            throw new IllegalArgumentException("invalid preparation identity or transaction");
        var table = SystemCollections.CACHE_OPERATOR_CLEANUP.on(database);
        table.insertOne(session, new Document("_id", MongoPipelinePreparationFacts.scope(scope)).append("formatVersion", 1)
                .append(PREPARATION_ID, preparationId).append("revision", 0L).append("databases", List.of()).append(SHAPES, List.of()).append(PLACEMENTS, List.of()));
    }

    static void requireInitial(ClientSession session, MongoDatabase database, PipelineIntentScope scope, String preparationId) {
        requireInitial(session, database, scope, preparationId, true);
    }

    static void requireInitial(ClientSession session, MongoDatabase database, PipelineIntentScope scope, String preparationId,
            boolean verifyStructure) {
        if (verifyStructure) {
            new MongoCacheMetadataStructure(database, MongoRateHistoryStore.DEFAULT_RETENTION).verifyFacet(SystemCollections.CACHE_OPERATOR_CLEANUP);
        }
        Document root = require(session, database, scope);
        if (!preparationId.equals(root.get(PREPARATION_ID)) || !Long.valueOf(0).equals(root.get("revision"))
                || !root.getList("databases", Document.class).isEmpty() || !root.getList(SHAPES, Document.class).isEmpty() || !root.getList(PLACEMENTS, Document.class).isEmpty())
            throw MongoCachePipelinePreparations.rebuild(scope);
    }

    static Document require(ClientSession session, MongoDatabase database, PipelineIntentScope scope) {
        return require(session, database, scope, null);
    }

    static Document require(ClientSession session, MongoDatabase database, PipelineIntentScope scope, Document claimRow) {
        Document root = SystemCollections.CACHE_OPERATOR_CLEANUP.on(database).find(session, new Document("_id", MongoPipelinePreparationFacts.scope(scope))).first();
        return decode(session, database, scope, root, true, true, claimRow);
    }

    private static Document decode(ClientSession session, MongoDatabase database, PipelineIntentScope scope, Document root, boolean current) {
        return decode(session, database, scope, root, current, current, null);
    }

    private static Document decode(ClientSession session, MongoDatabase database, PipelineIntentScope scope, Document root,
                                   boolean current, boolean requireCurrentPreparation) {
        return decode(session, database, scope, root, current, requireCurrentPreparation, null);
    }

    private static Document decode(ClientSession session, MongoDatabase database, PipelineIntentScope scope, Document root,
                                   boolean current, boolean requireCurrentPreparation, Document claimRow) {
        try {
            Set<String> expected = expectedFields(root, scope, current);
            if (root == null || !root.keySet().equals(expected) || !MongoPipelinePreparationFacts.scope(scope).equals(root.get("_id"))
                    || !Integer.valueOf(1).equals(root.get("formatVersion")) || !(root.get("revision") instanceof Long revision)
                    || revision < 0 || revision == Long.MAX_VALUE || !(root.get(PREPARATION_ID) instanceof String preparationId)
                    || !UUID.fromString(preparationId).toString().equals(preparationId)) throw unreadable(scope);
            var databases = documents(root, "databases", scope);
            var shapes = documents(root, SHAPES, scope);
            var placements = documents(root, PLACEMENTS, scope);
            if (revision != (long) databases.size() + shapes.size() + placements.size()) throw unreadable(scope);
            if (requireCurrentPreparation) {
                requireCurrentPreparation(session, database, scope, preparationId, claimRow);
            }
            Set<String> databaseNames = validateDatabases(databases, database, scope);
            validateShapes(shapes, databaseNames, database, scope);
            validatePlacements(placements, shapes, databaseNames, database, scope);
            return root;
        } catch (IllegalArgumentException | ClassCastException | NullPointerException invalid) { throw unreadable(scope); }
    }

    private static Set<String> expectedFields(Document root, PipelineIntentScope scope, boolean current) {
        Set<String> expected = new HashSet<>(FIELDS);
        if (!current) {
            expected.add(RETIREMENT);
            return expected;
        }
        if (root != null && root.containsKey(RETIREMENT)) throw MongoCachePipelineAccess.claimFenced();
        if (root != null && root.containsKey(MongoLocalNestWrites.FIELD)) {
            if (!MongoLocalNestWrites.valid(root.get(MongoLocalNestWrites.FIELD), scope)) throw unreadable(scope);
            expected.add(MongoLocalNestWrites.FIELD);
        }
        return expected;
    }

    private static void requireCurrentPreparation(ClientSession session, MongoDatabase database,
            PipelineIntentScope scope, String preparationId, Document claimRow) {
        Document claim = claimRow;
        if (claim == null) {
            var key = new io.tapstate.spi.store.WorkloadClaimKey(scope.clusterId(),
                    io.tapstate.spi.store.WorkloadClaimType.PIPELINE_ACTUATION, scope.pipelineId());
            claim = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database)
                    .find(session, new Document("_id", MongoWorkloadClaimStore.id(key))).first();
        }
        if (claim == null || !(claim.get("pipelinePreparation") instanceof Document preparation)
                || !preparationId.equals(preparation.get(PREPARATION_ID))) throw unreadable(scope);
    }

    private static Set<String> validateDatabases(List<Document> databases, MongoDatabase database, PipelineIntentScope scope) {
        Set<String> databaseNames = new HashSet<>();
        for (Document prepared : databases) {
            if (!prepared.keySet().equals(Set.of(DATABASE_FIELD, OPERATION_ID)) || !(prepared.get(DATABASE_FIELD) instanceof String name)
                    || name.isBlank() || name.equals(database.getName()) || !databaseNames.add(name)
                    || !(prepared.get(OPERATION_ID) instanceof String operation)
                    || !UUID.fromString(operation).toString().equals(operation)) throw unreadable(scope);
        }
        return databaseNames;
    }

    private static void validateShapes(List<Document> shapes, Set<String> databaseNames,
            MongoDatabase database, PipelineIntentScope scope) {
        Set<Document> unique = new HashSet<>();
        Set<String> steps = new HashSet<>();
        for (Document shape : shapes) {
            if (!shape.keySet().equals(Set.of(DATABASE_FIELD, STEP_ID)) || !(shape.get(DATABASE_FIELD) instanceof String db) || db.isBlank()
                    || (!db.equals(database.getName()) && !databaseNames.contains(db))
                    || !(shape.get(STEP_ID) instanceof String step) || OperatorStateText.decode(step).isBlank()
                    || !unique.add(shape) || !steps.add(step)) throw unreadable(scope);
        }
    }

    private static void validatePlacements(List<Document> placements, List<Document> shapes, Set<String> databaseNames,
            MongoDatabase database, PipelineIntentScope scope) {
        Set<Document> unique = new HashSet<>();
        for (Document location : placements) {
            OperatorPlacement decoded = placement(scope, location);
            if (!location.equals(location(decoded)) || !unique.add(location)) throw unreadable(scope);
            if (!decoded.database().equals(database.getName()) && (decoded.resource() != OperatorPlacement.Resource.NEST_STATE
                    || !databaseNames.contains(decoded.database()))) throw unreadable(scope);
            if (decoded.resource() == OperatorPlacement.Resource.NEST_STATE
                    && !shapes.contains(shape(decoded.database(), decoded.stepId()))) throw unreadable(scope);
        }
    }

    /** Frozen old locations remain verifiable after the canonical claim points to its successor. */
    static void retire(ClientSession session, MongoDatabase database, io.tapstate.spi.store.PipelineRebuildPreparation original) {
        retire(session, database, original, null);
    }

    static void retire(ClientSession session, MongoDatabase database, io.tapstate.spi.store.PipelineRebuildPreparation original, Document claimRow) {
        var scope = original.request().originalScope(); Document root = require(session, database, scope, claimRow);
        if (!original.previousPreparationId().equals(root.get(PREPARATION_ID))) throw unreadable(scope);
        Document marker = retirement(original); marker.append("contentHash", frozenHash(root, marker));
        MongoLocalNestWrites.revoke(session, database, scope, root);
        if (SystemCollections.CACHE_OPERATOR_CLEANUP.on(database).updateOne(session,
                new Document("_id", root.get("_id")).append(PREPARATION_ID, root.get(PREPARATION_ID))
                        .append("revision", root.get("revision")).append(RETIREMENT, new Document("$exists", false)),
                new Document("$set", new Document(RETIREMENT, marker))).getMatchedCount() != 1)
            throw new IllegalStateException("operator inventory changed inside its retirement transaction");
    }

    static Document requireRetired(ClientSession session, MongoDatabase database, io.tapstate.spi.store.PipelineRebuildPreparation original) {
        return requireRetired(session, database, original, true);
    }

    static Document requireRetired(ClientSession session, MongoDatabase database, io.tapstate.spi.store.PipelineRebuildPreparation original,
            boolean verifyStructure) {
        var scope = original.request().originalScope();
        if (verifyStructure) {
            new MongoCacheMetadataStructure(database, MongoRateHistoryStore.DEFAULT_RETENTION).verifyFacet(SystemCollections.CACHE_OPERATOR_CLEANUP);
        }
        Document root = SystemCollections.CACHE_OPERATOR_CLEANUP.on(database).find(session,
                new Document("_id", MongoPipelinePreparationFacts.scope(scope))).first();
        decode(session, database, scope, root, false);
        var expected = retirement(original); expected.append("contentHash", frozenHash(root, expected));
        if (!original.previousPreparationId().equals(root.get(PREPARATION_ID)) || !expected.equals(root.get(RETIREMENT))) throw unreadable(scope);
        return root;
    }

    static String retireDeletion(ClientSession session,MongoDatabase database,io.tapstate.spi.store.PipelineRetirementPreparation original,
            io.tapstate.spi.store.WorkloadClaimFence retired,long epoch,long writeFence) {
        return retireDeletion(session, database, original, retired, epoch, writeFence, null);
    }

    static String retireDeletion(ClientSession session,MongoDatabase database,io.tapstate.spi.store.PipelineRetirementPreparation original,
            io.tapstate.spi.store.WorkloadClaimFence retired,long epoch,long writeFence,Document claimRow) {
        var scope=original.request().scope();var root=require(session,database,scope,claimRow);
        if(!original.previousPreparation().preparationId().equals(root.get(PREPARATION_ID)))throw unreadable(scope);
        var marker=new Document("phase","RETIRED").append("purpose","DELETE").append(OPERATION_ID,original.request().operationId())
                .append("definitionHash",original.request().definitionHash()).append("privateScopesHash",original.privateScopesHash())
                .append("privateScopesCount",original.privateScopesCount()).append("claim",WorkloadClaimDocuments.stored(retired))
                .append("checkpointEpoch",epoch).append("runtimeWriteFence",writeFence);
        String hash=frozenHash(root,marker);marker.append("contentHash",hash);
        MongoLocalNestWrites.revoke(session, database, scope, root);
        if(SystemCollections.CACHE_OPERATOR_CLEANUP.on(database).updateOne(session,new Document("_id",root.get("_id"))
                        .append(PREPARATION_ID,root.get(PREPARATION_ID)).append("revision",root.get("revision")).append(RETIREMENT,new Document("$exists",false)),
                new Document("$set",new Document(RETIREMENT,marker))).getMatchedCount()!=1)throw unreadable(scope);
        return hash;
    }
    static Document requireDeleted(ClientSession session,MongoDatabase database,io.tapstate.spi.store.PipelineRetiredState original) {
        var root=SystemCollections.CACHE_OPERATOR_CLEANUP.on(database).find(session,new Document("_id",MongoPipelinePreparationFacts.scope(original.scope()))).first();
        decode(session,database,original.scope(),root,false);
        if(!original.preparationId().equals(root.get(PREPARATION_ID)) || !(root.get(RETIREMENT) instanceof Document marker)
                || !marker.keySet().equals(Set.of("phase","purpose",OPERATION_ID,"definitionHash","privateScopesHash","privateScopesCount","claim","checkpointEpoch","runtimeWriteFence","contentHash")))throw unreadable(original.scope());
        var payload=new Document(marker);payload.remove("contentHash");
        if(!"RETIRED".equals(marker.get("phase")) || !"DELETE".equals(marker.get("purpose")) || !original.operationId().equals(marker.get(OPERATION_ID))
                || !WorkloadClaimDocuments.stored(original.claim()).equals(marker.get("claim")) || !Long.valueOf(original.epoch()).equals(marker.get("checkpointEpoch"))
                || !Long.valueOf(original.writeFence()).equals(marker.get("runtimeWriteFence")) || !original.inventoryHash().equals(marker.get("contentHash"))
                || !original.inventoryHash().equals(frozenHash(root,payload)))throw unreadable(original.scope());
        return root;
    }

    static io.tapstate.spi.store.RetiredPipelinePayloads.Original frozen(ClientSession session,MongoDatabase database,PipelineIntentScope scope,Document root) {
        decode(session,database,scope,root,false);
        try {
            var marker=root.get(RETIREMENT,Document.class);var payload=new Document(marker);payload.remove("contentHash");
            if(!"RETIRED".equals(marker.get("phase")) || !(marker.get(OPERATION_ID) instanceof String operation) || operation.isBlank()
                    || !(marker.get("contentHash") instanceof String hash) || !hash.equals(frozenHash(root,payload)))throw unreadable(scope);
            if(marker.containsKey("purpose")) {
                var retired=new io.tapstate.spi.store.PipelineRetiredState(scope,operation,WorkloadClaimDocuments.readPipeline(marker.get("claim",Document.class)),
                        marker.getLong("checkpointEpoch"),marker.getLong("runtimeWriteFence"),root.getString(PREPARATION_ID),hash);
                requireDeleted(session,database,retired);
                if(!(marker.get("definitionHash") instanceof String definition) || !definition.matches("[a-f0-9]{64}")
                        || !(marker.get("privateScopesHash") instanceof String notes) || !notes.matches("[a-f0-9]{64}")
                        || !(marker.get("privateScopesCount") instanceof Integer count) || count<0)throw unreadable(scope);
            } else {
                if(!marker.keySet().equals(Set.of("phase",OPERATION_ID,"confirmationHash","targetScope","targetPreparationId","contentHash"))
                        || !(marker.get("confirmationHash") instanceof String confirmation) || !confirmation.matches("[a-f0-9]{64}"))throw unreadable(scope);
                var target=MongoPipelinePreparationFacts.scope(marker.get("targetScope",Document.class));
                if(!MongoPipelineRetirementFacts.sameBusiness(scope,target) || !scope.pipelineId().equals(target.pipelineId()) || scope.stateGeneration()>=Long.MAX_VALUE-1
                        || target.stateGeneration()!=scope.stateGeneration()+1 || !UUID.fromString(marker.getString("targetPreparationId")).toString().equals(marker.get("targetPreparationId")))throw unreadable(scope);
            }
            return new io.tapstate.spi.store.RetiredPipelinePayloads.Original(scope,operation,root.getString(PREPARATION_ID),hash);
        } catch(IllegalArgumentException|NullPointerException|ClassCastException invalid){throw unreadable(scope);}
    }

    private static Document retirement(io.tapstate.spi.store.PipelineRebuildPreparation original) {
        return new Document("phase", "RETIRED").append(OPERATION_ID, original.request().operationId())
                .append("confirmationHash", original.confirmationHash())
                .append("targetScope", MongoPipelinePreparationFacts.scope(original.request().targetScope()))
                .append("targetPreparationId", original.preparationId());
    }

    private static String frozenHash(Document root, Document marker) {
        return io.tapstate.core.model.canonical.CanonicalHash.ofText(io.tapstate.core.common.JsonWriter.write(
                new Document("scope", root.get("_id")).append(PREPARATION_ID, root.get(PREPARATION_ID))
                        .append("revision", root.get("revision")).append("databases", root.get("databases")).append(SHAPES, root.get(SHAPES))
                        .append(PLACEMENTS, root.get(PLACEMENTS)).append(RETIREMENT, marker)));
    }

    static Set<String> registeredDatabases(ClientSession session, MongoDatabase database,
            io.tapstate.spi.store.CacheBusinessScope scope) {
        var filter = new Document("_id.clusterId", scope.clusterId()).append("_id.bindingVersion", scope.bindingVersion())
                .append("_id.cacheIncarnation", scope.cacheIncarnation()).append("databases.0", new Document("$exists", true));
        var registered = new java.util.TreeMap<String, String>();
        try (var rows = SystemCollections.CACHE_OPERATOR_CLEANUP.on(database).find(session, filter).batchSize(64).iterator()) {
            while (rows.hasNext()) {
                var row = rows.next();
                var owner = MongoPipelinePreparationFacts.scope(row.get("_id", Document.class));
                decode(session, database, owner, row, !row.containsKey(RETIREMENT), false);
                for (var entry : row.getList("databases", Document.class)) {
                    var name = entry.getString(DATABASE_FIELD);
                    var operation = entry.getString(OPERATION_ID);
                    var previous = registered.putIfAbsent(name, operation);
                    if (previous != null && !previous.equals(operation)) throw unreadable(owner);
                }
            }
        }
        return java.util.Collections.unmodifiableSet(registered.navigableKeySet());
    }

    /** Historical identity facts do not borrow another Pipeline's current execution authority. */
    static java.util.Optional<String> databaseHistory(ClientSession session, MongoDatabase database, io.tapstate.spi.store.CacheBusinessScope scope, String target) {
        var filter = new Document("_id.clusterId", scope.clusterId()).append("_id.bindingVersion", scope.bindingVersion())
                .append("_id.cacheIncarnation", scope.cacheIncarnation()).append("databases.database", target);
        String original = null;
        try (var rows = SystemCollections.CACHE_OPERATOR_CLEANUP.on(database).find(session, filter).batchSize(64).iterator()) {
            while (rows.hasNext()) {
                Document row = rows.next();
                PipelineIntentScope owner;
                try { owner = MongoPipelinePreparationFacts.scope(row.get("_id", Document.class)); }
                catch (RuntimeException invalid) { throw new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "operator", "field", "operator-inventory"), null); }
                decode(session, database, owner, row, !row.containsKey(RETIREMENT), false);
                for (Document held : row.getList("databases", Document.class)) {
                    if (!target.equals(held.get(DATABASE_FIELD))) continue;
                    String operation = held.getString(OPERATION_ID);
                    if (original != null && !original.equals(operation)) throw unreadable(owner);
                    original = operation;
                }
            }
        }
        return java.util.Optional.ofNullable(original);
    }

    static void requireDatabase(Document root, String target, String operationId, PipelineIntentScope scope) {
        var wanted = new Document(DATABASE_FIELD, target).append(OPERATION_ID, operationId);
        if (!root.getList("databases", Document.class).contains(wanted)) throw unreadable(scope);
    }

    static void rememberDatabase(ClientSession session, MongoDatabase database, PipelineIntentScope scope,
                                 Document root, String target, String operationId) {
        var wanted = new Document(DATABASE_FIELD, target).append(OPERATION_ID, operationId);
        var prepared = new ArrayList<>(root.getList("databases", Document.class));
        for (Document held : prepared) {
            if (target.equals(held.get(DATABASE_FIELD))) {
                if (!wanted.equals(held)) throw unreadable(scope);
                return;
            }
        }
        prepared.add(wanted); update(session, database, scope, root, "databases", prepared);
    }

    static boolean knowsShape(Document root, String database, String step) { return root.getList(SHAPES, Document.class).contains(shape(database, step)); }

    static void requireShapeDatabase(Document root, String database, String step) {
        String encoded = OperatorStateText.encode(step);
        for (Document shape : root.getList(SHAPES, Document.class)) {
            if (encoded.equals(shape.get(STEP_ID)) && !database.equals(shape.get(DATABASE_FIELD))) throw MongoCachePipelineAccess.fenced();
        }
    }

    static void rememberShape(ClientSession session, MongoDatabase database, PipelineIntentScope scope, Document root, String targetDatabase, String step) {
        requireShapeDatabase(root, targetDatabase, step);
        var wanted = shape(targetDatabase, step);
        if (root.getList(SHAPES, Document.class).contains(wanted)) throw unreadable(scope);
        var shapes = new ArrayList<>(root.getList(SHAPES, Document.class)); shapes.add(wanted);
        update(session, database, scope, root, SHAPES, shapes);
    }

    static boolean knowsPlacement(Document root, OperatorPlacement placement) { return root.getList(PLACEMENTS, Document.class).contains(location(placement)); }

    static void rememberPlacement(ClientSession session, MongoDatabase database, Document root, OperatorPlacement placement) {
        Document wanted = location(placement);
        if (root.getList(PLACEMENTS, Document.class).contains(wanted)) return;
        var locations = new ArrayList<>(root.getList(PLACEMENTS, Document.class)); locations.add(wanted);
        update(session, database, placement.scope(), root, PLACEMENTS, locations);
    }

    private static void update(ClientSession session, MongoDatabase database, PipelineIntentScope scope, Document root, String field, List<Document> values) {
        long revision = root.getLong("revision"); if (revision == Long.MAX_VALUE - 1) throw unreadable(scope);
        if (SystemCollections.CACHE_OPERATOR_CLEANUP.on(database).updateOne(session,
                new Document("_id", MongoPipelinePreparationFacts.scope(scope)).append(PREPARATION_ID, root.get(PREPARATION_ID)).append("revision", revision),
                new Document("$set", new Document(field, values)).append("$inc", new Document("revision", 1L))).getMatchedCount() != 1)
            throw new IllegalStateException("operator inventory changed within its transaction snapshot");
    }

    static Document location(OperatorPlacement placement) {
        return new Document(DATABASE_FIELD, placement.database()).append("resource", placement.resource().name())
                .append(STEP_ID, OperatorStateText.encode(placement.stepId())).append("pathId", OperatorStateText.encode(placement.pathId()))
                .append("namespace", OperatorStateText.encode(placement.namespace()));
    }

    static OperatorPlacement placement(PipelineIntentScope scope, Document location) {
        if (!location.keySet().equals(Set.of(DATABASE_FIELD, "resource", STEP_ID, "pathId", "namespace"))) throw unreadable(scope);
        return new OperatorPlacement(scope, location.getString(DATABASE_FIELD), OperatorPlacement.Resource.valueOf(location.getString("resource")),
                OperatorStateText.decode(location.getString(STEP_ID)), OperatorStateText.decode(location.getString("pathId")), OperatorStateText.decode(location.getString("namespace")));
    }
    private static Document shape(String database, String step) { return new Document(DATABASE_FIELD, database).append(STEP_ID, OperatorStateText.encode(step)); }
    private static List<Document> documents(Document root, String field, PipelineIntentScope scope) {
        if (!(root.get(field) instanceof List<?> values) || values.stream().anyMatch(value -> !(value instanceof Document))) throw unreadable(scope);
        return root.getList(field, Document.class);
    }
    private static TapstateException unreadable(PipelineIntentScope scope) { return new TapstateException(IoError.DOCUMENT_UNREADABLE,
            Map.of("id", scope.pipelineId(), "field", "operator-inventory"), null); }
}
