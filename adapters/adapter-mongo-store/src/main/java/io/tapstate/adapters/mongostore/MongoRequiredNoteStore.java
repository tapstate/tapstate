package io.tapstate.adapters.mongostore;

import com.mongodb.ErrorCategory;
import com.mongodb.MongoException;
import com.mongodb.ReadConcern;
import com.mongodb.WriteConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.UpdateOptions;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineStateMapping;
import io.tapstate.spi.store.RequiredNoteOwner;
import io.tapstate.spi.store.RequiredNoteOrigin;
import io.tapstate.spi.store.RequiredNoteCarry;
import io.tapstate.spi.store.RequiredNoteScope;
import io.tapstate.spi.store.RequiredNoteStore;
import io.tapstate.spi.store.RequiredNoteRetirement;
import io.tapstate.spi.store.RequiredNoteValue;
import org.bson.Document;
import org.bson.types.MinKey;

import java.util.Base64;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;

/** Configuration-only note CAS, clear generations and persistent shared-carry barriers. */
public final class MongoRequiredNoteStore implements RequiredNoteStore {
    private static final com.mongodb.client.model.Collation EXACT_NAMES = com.mongodb.client.model.Collation.builder().locale("simple").build();
    private static final TransactionOptions TRANSACTION = TransactionOptions.builder()
            .readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.MAJORITY.withJournal(true)).build();
    private static final String ALL_KEYS = "cleared";
    private static final String OPERATION_ID = "operationId";
    private static final String FROM_GENERATION = "fromGeneration";
    private final MongoClient client;
    private final MongoDatabase database;
    private final MongoCollection<Document> scopes;
    private final MongoCollection<Document> notes;
    private final MongoCollection<Document> migrations;
    private final MongoCollection<Document> carryRows;
    private final MongoCollection<Document> origins;
    private final MongoCollection<Document> identity;
    private final MongoCollection<Document> operators;
    private final SourceConfigCipherProvider ciphers;
    private final Runnable requireActive;
    private final Retirement retirement;
    private record Retirement(RequiredNoteScope scope, String operationId, MongoCacheRecoveryStore.Permission recovery) {
        Retirement(RequiredNoteScope scope, String operationId) { this(scope, operationId, null); }
    }

    public MongoRequiredNoteStore(MongoClient client, MongoDatabase database, SourceConfigCipher cipher) {
        this(client, database, SourceConfigCipherProvider.fixed(Objects.requireNonNull(cipher, "cipher")));
    }

    MongoRequiredNoteStore(MongoClient client, MongoDatabase database, SourceConfigCipherProvider ciphers) {
        this.client = Objects.requireNonNull(client, "client");
        this.database = Objects.requireNonNull(database, "database");
        this.scopes = durable(SystemCollections.PDK_NOTE_SCOPES.on(database));
        this.notes = durable(SystemCollections.PDK_NOTES.on(database));
        this.migrations = durable(SystemCollections.PDK_NOTE_MIGRATIONS.on(database));
        this.carryRows = durable(SystemCollections.PDK_NOTE_CARRIES.on(database));
        this.origins = durable(SystemCollections.PDK_NOTE_ORIGINS.on(database));
        this.identity = durable(SystemCollections.CONFIG_CLUSTER_IDENTITY.on(database));
        this.operators = durable(SystemCollections.OPERATOR_GENERATIONS.on(database));
        this.ciphers = Objects.requireNonNull(ciphers, "ciphers");
        this.requireActive = () -> {};
        this.retirement = null;
    }

    private MongoRequiredNoteStore(MongoRequiredNoteStore original, Runnable additionalGuard) {
        this(original, additionalGuard, original.retirement);
    }

    private MongoRequiredNoteStore(MongoRequiredNoteStore original, Runnable additionalGuard, Retirement retirement) {
        this.retirement = retirement;
        this.client = original.client;
        this.database = original.database;
        this.scopes = original.scopes;
        this.notes = original.notes;
        this.migrations = original.migrations;
        this.carryRows = original.carryRows;
        this.origins = original.origins;
        this.identity = original.identity;
        this.operators = original.operators;
        this.ciphers = original.ciphers;
        this.requireActive = () -> {
            original.requireActive.run();
            additionalGuard.run();
        };
    }

    boolean belongsTo(MongoClient expected,String name){return client==expected && scopes.getNamespace().getDatabaseName().equals(name);}

    @Override
    public RequiredNoteStore guardedBy(Runnable additionalGuard) {
        return new MongoRequiredNoteStore(this, Objects.requireNonNull(additionalGuard, "additionalGuard"));
    }

    /** Controlled installation prepares declared indexes before any private connector scope is published. */
    static void prepareIndexes(MongoDatabase database) {
        StoreIo.run(() -> {
            for (var table : List.of(SystemCollections.PDK_NOTE_ORIGINS, SystemCollections.PDK_NOTE_CARRIES)) {
                for (var index : table.indexes()) IndexEnsure.createIfAbsent(table.on(database), index);
            }
        });
    }

    private static MongoCollection<Document> durable(MongoCollection<Document> collection) {
        return collection.withReadConcern(ReadConcern.MAJORITY)
                .withWriteConcern(WriteConcern.MAJORITY.withJournal(true));
    }

    @Override
    public RequiredNoteScope initialize(RequiredNoteOwner owner) {
        requireOrdinary();
        Objects.requireNonNull(owner, "owner");
        var prepared = MongoStructureFailureScope.inspectOnFailure(client, () -> StoreIo.call(() -> {
            for (int attempt = 0; ; attempt++) {
                try {
                    return transaction(session -> initialize(session, owner));
                } catch (MongoException raced) {
                    if (attempt >= 2 || ErrorCategory.fromErrorCode(raced.getCode()) != ErrorCategory.DUPLICATE_KEY) {
                        throw raced;
                    }
                }
            }
        }));
        if (owner.kind() != RequiredNoteOwner.Kind.GLOBAL) requireActive.run();
        return prepared;
    }

    /** Authoring reserves new identities inside its existing configuration transaction. */
    RequiredNoteScope initialize(ClientSession session, RequiredNoteOwner owner) {
        return initialize(session,owner,false);
    }
    private RequiredNoteScope initialize(ClientSession session,RequiredNoteOwner owner,boolean authoringOnly) {
        cipherForWrite(session);
        checkOwner(session, owner, true,authoringOnly);
        Document existing = scopes.find(session, byScope(owner)).first();
        if (existing == null) {
            refuseRetainedFacts(session, owner);
            if (owner.kind() == RequiredNoteOwner.Kind.CHAIN && MongoCaptureCancellation.next(session, database, owner) != 1)
                throw unavailable();
            existing = newScope(owner);
            scopes.insertOne(session, existing);
        }
        return scopeOf(owner, existing);
    }

    private static Document newScope(RequiredNoteOwner owner) {
        return new Document("_id", scopeId(owner)).append("ownerKind", owner.kind().name())
                .append("ownerId", owner.ownerId()).append("generation", 1L).append("writeFence", 0L)
                .append("outgoingCarries", 0L).append("incomingCarries", 0L).append("originGeneration", 0L);
    }

    void reserveSharedCapture(ClientSession session, RequiredNoteOwner owner, boolean known, long generation) {
        inspectSharedOrigin(session, owner, known);
        if (!known) {
            cipherForWrite(session);
            scopes.insertOne(session, newScope(owner).append("generation", generation));
        }
    }

    void freezeUnopened(ClientSession session, RequiredNoteOwner owner, long generation) {
        if (inspectSharedOrigin(session, owner, true).isPresent()) throw unavailable();
        var empty = newScope(owner).append("generation", generation);
        if (!empty.equals(scopes.find(session, byScope(owner)).first())
                || scopes.updateOne(session, empty, new Document("$inc", new Document("writeFence", 1L)))
                        .getMatchedCount() != 1) throw unavailable();
    }

    Document requireFrozen(ClientSession session, RequiredNoteOwner owner, long generation) {
        requireOrdinary();
        checkBinding(session, owner);
        refuseRetainedFacts(session, owner);
        var frozen = newScope(owner).append("generation", generation).append("writeFence", 1L);
        if (!frozen.equals(scopes.find(session, byScope(owner)).first())) throw unavailable();
        return frozen;
    }

    void withdrawUnopened(ClientSession session, RequiredNoteOwner owner, long generation) {
        var frozen = requireFrozen(session, owner, generation);
        if (scopes.deleteOne(session, frozen).getDeletedCount() != 1) throw unavailable();
    }

    /** CONFIG authoring may preserve or reserve a name, but this method never exposes its old values or origin. */
    void reserveAuthoring(ClientSession session,RequiredNoteOwner owner,boolean known) {
        requireOrdinary();
        if(known) {
            checkOwner(session,owner,false,true);
            scopeOf(owner,scopes.find(session,byScope(owner)).first());
        } else initialize(session,owner,true);
    }

    /** All owners were derived from the publication's original CONFIG transaction. */
    void reservePublication(ClientSession session, Document cluster, Document operator, RequiredNoteOwner global,
            List<RequiredNoteOwner> known, List<RequiredNoteOwner> added) {
        requireOrdinary();
        if (known.size() + added.size() > 128) {
            open(session, global);
            for (var owner : known) reserveAuthoring(session, owner, true);
            for (var owner : added) reserveAuthoring(session, owner, false);
            return;
        }
        checkBinding(cluster, global);
        var owners = new java.util.LinkedHashMap<Document, RequiredNoteOwner>();
        owners.put(scopeId(global), global);
        for (var owner : known) owners.put(scopeId(owner), owner);
        for (var owner : added) owners.putIfAbsent(scopeId(owner), owner);
        var rows = new java.util.HashMap<Document, Document>();
        for (var row : scopes.find(session, new Document("_id", new Document("$in", List.copyOf(owners.keySet()))))
                .collation(EXACT_NAMES)) {
            if (!(row.get("_id") instanceof Document key) || !owners.containsKey(key) || rows.put(key, row) != null)
                throw unavailable();
        }
        scopeOf(global, rows.get(scopeId(global)));
        for (var owner : known) scopeOf(owner, rows.get(scopeId(owner)));
        MongoCacheRecoveryFacts.read(operator);
        if (added.isEmpty()) return;
        cipherForWrite(session);
        var fresh = new java.util.LinkedHashMap<Document, Document>();
        for (var owner : added) {
            var key = scopeId(owner);
            var existing = rows.get(key);
            if (existing != null) scopeOf(owner, existing);
            else fresh.putIfAbsent(key, new Document("_id", key).append("ownerKind", owner.kind().name())
                    .append("ownerId", owner.ownerId()).append("generation", 1L).append("writeFence", 0L)
                    .append("outgoingCarries", 0L).append("incomingCarries", 0L).append("originGeneration", 0L));
        }
        if (!fresh.isEmpty()) refusePublicationRetainedFacts(session, global.bindingVersion(), fresh.keySet().stream()
                .map(key -> key.getString("namespace")).toList());
        var owner = added.getFirst();
        var fence = operator.getLong("noteWriteFence");
        var filter = new Document("_id", owner.ownerId()).append("stateGeneration", owner.stateGeneration())
                .append("phase", "ACTIVE").append("noteWriteFence", fence);
        if (operators.updateOne(session, filter, new Document("$inc", new Document("noteWriteFence", (long) added.size())))
                .getMatchedCount() != 1) throw unavailable();
        if (!fresh.isEmpty()) scopes.insertMany(session, List.copyOf(fresh.values()));
    }

    private void refusePublicationRetainedFacts(ClientSession session, long binding, List<String> namespaces) {
        var names = new Document("$in", namespaces);
        var prefix = new Document("_id.bindingVersion", binding).append("_id.namespace", names);
        var projection = new Document("_id", 1);
        if (notes.find(session, prefix).projection(projection).first() != null
                || origins.find(session, prefix).projection(projection).first() != null
                || migrations.find(session, prefix).projection(projection).first() != null
                || carryRows.find(session, new Document("$or", List.of(
                        new Document("_id.sourceBindingVersion", binding).append("_id.sourceNamespace", names),
                        new Document("_id.sharedBindingVersion", binding).append("_id.sharedNamespace", names))))
                        .projection(projection).first() != null) throw unavailable();
    }

    private void refuseRetainedFacts(ClientSession session, RequiredNoteOwner owner) {
        Document prefix = new Document("_id.bindingVersion", owner.bindingVersion())
                .append("_id.namespace", owner.namespace());
        if (notes.find(session, prefix).projection(new Document("_id", 1)).first() != null
                || origins.find(session, prefix).projection(new Document("_id", 1)).first() != null
                || migrations.find(session, prefix).projection(new Document("_id", 1)).first() != null
                || carryRows.find(session, new Document("$or", List.of(
                        new Document("_id.sourceBindingVersion", owner.bindingVersion())
                                .append("_id.sourceNamespace", owner.namespace()),
                        new Document("_id.sharedBindingVersion", owner.bindingVersion())
                                .append("_id.sharedNamespace", owner.namespace()))))
                        .projection(new Document("_id", 1)).first() != null) {
            throw unavailable();
        }
    }

    RequiredNoteScope open(ClientSession session, RequiredNoteOwner owner) {
        checkOwner(session, owner, false);
        return scopeOf(owner, scopes.find(session, byScope(owner)).first());
    }

    @Override
    public RequiredNoteScope open(RequiredNoteOwner owner) {
        Objects.requireNonNull(owner, "owner");
        return StoreIo.call(() -> transaction(session -> open(session, owner), true));
    }

    @Override
    public PipelineScopes openPipelineScopes(RequiredNoteOwner primary, RequiredNoteOwner global) {
        if (retirement != null || primary.kind() != RequiredNoteOwner.Kind.PIPELINE
                || global.kind() != RequiredNoteOwner.Kind.GLOBAL
                || MongoValidationClaimObservation.lacksSnapshotRead(client))
            return RequiredNoteStore.super.openPipelineScopes(primary, global);
        return StoreIo.call(() -> {
            requireActive.run();
            var stages = pipelineNoteStages(primary);
            stages.add(noteScopeLookup(SystemCollections.PDK_NOTE_SCOPES, "global", scopeId(global)));
            var snapshot = MongoStartConfigRead.snapshot(database, stages);
            var operator = noteScopeRow(snapshot, "operator", primary.ownerId());
            var first = noteScopeRow(snapshot, "primary", scopeId(primary));
            var second = noteScopeRow(snapshot, "global", scopeId(global));
            if (operator == null || first == null || second == null)
                return RequiredNoteStore.super.openPipelineScopes(primary, global);
            checkBinding(snapshot, primary);
            checkPipelineOwner(operator, primary, false);
            var primaryScope = scopeOf(primary, first);
            checkBinding(snapshot, global);
            var globalScope = scopeOf(global, second);
            requireActive.run();
            return new PipelineScopes(primaryScope, globalScope);
        });
    }

    private static List<Document> pipelineNoteStages(RequiredNoteOwner owner) {
        var stages = MongoStartConfigRead.root();
        stages.add(new Document("$match", new Document("layoutId", MongoConfigurationDomain.LAYOUT)
                .append("bindingVersion", owner.bindingVersion())));
        stages.add(noteScopeLookup(SystemCollections.OPERATOR_GENERATIONS, "operator", owner.ownerId()));
        stages.add(noteScopeLookup(SystemCollections.PDK_NOTE_SCOPES, "primary", scopeId(owner)));
        return stages;
    }

    private static Document noteScopeLookup(SystemCollections table, String slot, Object key) {
        var bytes = new Document("$bsonSize", "$$ROOT");
        return MongoValidationClaimObservation.lookup(table, slot, key,
                new Document("_id", 1).append("boundedRow", new Document("$cond",
                        List.of(new Document("$lte", List.of(bytes, 64 * 1024)), "$$ROOT", false))));
    }

    private static Document noteScopeRow(Document snapshot, String slot, Object key) {
        return MongoStartConfigRead.row(snapshot, slot, key)
                .map(row -> row.get("boundedRow")).filter(Document.class::isInstance).map(Document.class::cast).orElse(null);
    }

    @Override
    public CaptureScopes openCaptureScopes(RequiredNoteOwner primary, RequiredNoteOwner global) {
        if (retirement != null || primary.kind() != RequiredNoteOwner.Kind.CHAIN || global.kind() != RequiredNoteOwner.Kind.GLOBAL)
            return RequiredNoteStore.super.openCaptureScopes(primary, global);
        return StoreIo.call(() -> {
            requireActive.run();
            if (!MongoValidationClaimObservation.lacksSnapshotRead(client)) {
                var stages = MongoStartConfigRead.root();
                capturedLookup(stages, SystemCollections.PDK_NOTE_SCOPES, "primary", byScope(primary));
                capturedLookup(stages, SystemCollections.PDK_NOTE_SCOPES, "global", byScope(global));
                var snapshot = MongoStartConfigRead.snapshot(database, stages);
                var first = capturedExact(snapshot, "primary", scopeId(primary));
                var second = capturedExact(snapshot, "global", scopeId(global));
                if (snapshot != null && "cluster".equals(snapshot.get("_id")) && first != null && second != null) {
                    checkBinding(snapshot, primary);
                    checkBinding(snapshot, global);
                    var result = new CaptureScopes(scopeOf(primary, first), scopeOf(global, second));
                    requireActive.run();
                    return result;
                }
            }
            return transaction(session -> {
                Document cluster = identity.find(session, new Document("_id", "cluster")).first();
                checkBinding(cluster, primary);
                checkBinding(cluster, global);
                return new CaptureScopes(scopeOf(primary, scopes.find(session, byScope(primary)).first()),
                        scopeOf(global, scopes.find(session, byScope(global)).first()));
            });
        });
    }

    @Override
    public RequiredNoteValue read(RequiredNoteScope scope, String key) {
        Objects.requireNonNull(key, "key");
        return StoreIo.call(() -> transaction(session -> {
            verifyScope(session, scope, false);
            return decode(scope, key, notes.find(session, byNote(scope, key)).first());
        }, true));
    }

    @Override
    public RequiredNoteScope prepareArtifactBinding(RequiredNoteOwner candidate, RequiredNoteOrigin expected,
            RequiredNoteScope previous) {
        requireOrdinary();
        if (candidate.kind() == RequiredNoteOwner.Kind.GLOBAL || previous != null
                && (candidate.equals(previous.owner()) || candidate.kind() != previous.owner().kind()
                    || candidate.bindingVersion() != previous.owner().bindingVersion()))
            throw unavailable();
        return transactionWithInspection(session -> {
            var cipher = cipherForWrite(session);
            var scope = candidate.kind() == RequiredNoteOwner.Kind.CHAIN
                    ? open(session, candidate) : initialize(session, candidate);
            var metadata = verifyScope(session, scope, true);
            var retained = retainedOrigin(session, scope, metadata);
            if (retained != null) {
                if (!retained.equals(expected) || !readyMarker(session, scope, retained)) throw originMismatch();
                return scope;
            }
            if (previous != null) {
                var oldMetadata = verifyScope(session, previous, false);
                var oldOrigin = retainedOrigin(session, previous, oldMetadata);
                if (oldOrigin == null || !oldOrigin.connectorId().equals(expected.connectorId())
                        || !java.util.Arrays.equals(oldOrigin.settings(), expected.settings())
                        || carryCount(oldMetadata, "outgoingCarries") != 0) throw unavailable();
                var filters = new Document("_id.bindingVersion", previous.owner().bindingVersion())
                        .append("_id.namespace", previous.owner().namespace()).append("_id.generation", previous.generation());
                try (var values = notes.find(session, filters).iterator()) {
                    while (values.hasNext()) {
                        var row = values.next();
                        var key = row.get("_id", Document.class).getString("key");
                        var value = decode(previous, key, row);
                        var copied = new Document("_id", noteId(scope, key)).append("revision", 1L)
                                .append("deleted", !value.present());
                        if (value.present()) copied.append("value", cipher.encrypt(context(scope, key, 1), "pdk-notes",
                                Base64.getUrlEncoder().withoutPadding().encodeToString(value.bytes())));
                        notes.insertOne(session, copied);
                    }
                }
            }
            origins.insertOne(session, originDocument(scope, expected, cipher).append("localArtifactReady", true));
            if (scopes.updateOne(session, byScope(candidate).append("generation", scope.generation())
                    .append("originGeneration", 0L), new Document("$set", new Document("originGeneration", scope.generation())))
                    .getMatchedCount() != 1) throw unavailable();
            return scope;
        });
    }

    void requireBinding(ClientSession session, io.tapstate.spi.store.ConnectorRunBindings.Binding binding) {
        var scope = binding.notes();
        var proof = retirement == null && !MongoValidationClaimObservation.lacksSnapshotRead(client)
                ? noteSnapshot(session, scope.owner()) : null;
        Document metadata;
        Document row;
        if (proof == null) {
            checkOwner(session, scope.owner(), false);
            metadata = verifyPhysicalScope(session, scope, true);
            row = origins.find(session, byScope(scope.owner())).first();
        } else {
            if (!scope.equals(proof.scope())) throw unavailable();
            metadata = proof.metadata();
            fencePhysicalScope(session, scope, metadata);
            row = proof.origin();
        }
        var origin = retainedOrigin(scope, metadata, row);
        if (origin == null || !origin.connectorId().equals(binding.connectorId())
                || !origin.artifactHash().equals(binding.sha256()) || !localReady(row)) throw unavailable();
    }

    @Override
    public RequiredNoteOrigin prepareOrigin(RequiredNoteScope scope, RequiredNoteOrigin origin) {
        requireOrdinary();
        requireOriginScope(scope);
        Objects.requireNonNull(origin, "origin");
        return transactionWithInspection(session -> {
            SourceConfigCipher cipher = cipherForWrite(session);
            var prepared = preparePipelineOrigin(session, scope, origin, cipher);
            if (prepared != null) return prepared;
            Document metadata = verifyScope(session, scope, true);
            RequiredNoteOrigin retained = retainedOrigin(session, scope, metadata);
            if (retained != null) {
                if (!retained.equals(origin)) throw originMismatch();
                return retained;
            }
            if (notes.find(session, new Document("_id.bindingVersion", scope.owner().bindingVersion())
                    .append("_id.namespace", scope.owner().namespace()).append("_id.generation", scope.generation())).first() != null) {
                throw unavailable();
            }
            origins.insertOne(session, originDocument(scope, origin, cipher));
            if (scopes.updateOne(session, byScope(scope.owner()).append("generation", scope.generation())
                            .append("originGeneration", 0L),
                    new Document("$set", new Document("originGeneration", scope.generation()))).getMatchedCount() != 1) throw unavailable();
            return origin;
        });
    }

    private RequiredNoteOrigin preparePipelineOrigin(ClientSession session, RequiredNoteScope scope,
            RequiredNoteOrigin origin, SourceConfigCipher cipher) {
        var owner = scope.owner();
        if (retirement != null || owner.kind() != RequiredNoteOwner.Kind.PIPELINE
                || MongoValidationClaimObservation.lacksSnapshotRead(client)) return null;
        var stages = pipelineNoteStages(owner);
        stages.add(noteScopeLookup(SystemCollections.PDK_NOTE_ORIGINS, "origin", scopeId(owner)));
        var snapshot = MongoStartConfigRead.snapshot(database, session, stages);
        var operator = noteScopeRow(snapshot, "operator", owner.ownerId());
        var metadata = noteScopeRow(snapshot, "primary", scopeId(owner));
        if (operator == null || metadata == null) return null;
        checkBinding(snapshot, owner);
        checkPipelineOwner(operator, owner, false);
        var operatorFence = new Document("_id", owner.ownerId()).append("stateGeneration", owner.stateGeneration())
                .append("phase", "ACTIVE").append("noteWriteFence", operator.getLong("noteWriteFence"));
        if (operators.updateOne(session, operatorFence, new Document("$inc", new Document("noteWriteFence", 1L)))
                .getMatchedCount() != 1) throw unavailable();
        if (!scopeOf(owner, metadata).equals(scope)) throw unavailable();
        long fence = metadata.getLong("writeFence");
        if (fence >= Long.MAX_VALUE - 1) throw unreadable("writeFence");
        var capturedOrigin = noteScopeRow(snapshot, "origin", scopeId(owner));
        // An absent or ambiguous lookup retains the origin collection's own predicate and collation.
        var retained = capturedOrigin == null ? retainedOrigin(session, scope, metadata)
                : retainedOrigin(scope, metadata, capturedOrigin);
        if (retained != null && !retained.equals(origin)) throw originMismatch();
        var filter = byScope(owner).append("generation", scope.generation()).append("writeFence", fence);
        var update = new Document("$inc", new Document("writeFence", 1L));
        if (retained == null) {
            if (notes.find(session, new Document("_id.bindingVersion", owner.bindingVersion())
                    .append("_id.namespace", owner.namespace()).append("_id.generation", scope.generation())).first() != null)
                throw unavailable();
            origins.insertOne(session, originDocument(scope, origin, cipher));
            filter.append("originGeneration", 0L);
            update.append("$set", new Document("originGeneration", scope.generation()));
        }
        if (scopes.updateOne(session, filter, update).getMatchedCount() != 1) throw unavailable();
        return origin;
    }

    @Override
    public RequiredNoteOrigin prepareSharedOrigin(RequiredNoteScope scope, RequiredNoteOrigin origin) {
        requireOrdinary();
        requireShared(scope);
        Objects.requireNonNull(origin, "origin");
        return transactionWithInspection(session -> {
            var snapshot = capturedStartup(session, scope.owner(), false);
            var capturedMetadata = capturedExact(snapshot, "noteScope", scopeId(scope.owner()));
            var capturedOrigin = capturedExact(snapshot, "noteOrigin", scopeId(scope.owner()));
            if (snapshot != null && capturedMetadata != null && capturedOrigin != null) {
                checkBinding(snapshot, scope.owner());
                var observed = scopeOf(scope.owner(), capturedMetadata);
                if (!scope.equals(observed)) throw unavailable();
                var retained = retainedOrigin(scope, capturedMetadata, capturedOrigin);
                if (retained != null) {
                    if (!retained.equals(origin)) throw originMismatch();
                    long fence = capturedMetadata.getLong("writeFence");
                    if (fence >= Long.MAX_VALUE - 1) throw unreadable("writeFence");
                    if (scopes.updateOne(session, byScope(scope.owner()).append("generation", scope.generation())
                                    .append("writeFence", fence), new Document("$inc", new Document("writeFence", 1L)))
                            .getMatchedCount() != 1) throw unavailable();
                    return retained;
                }
            }
            SourceConfigCipher cipher = cipherForWrite(session);
            Document metadata = verifyScope(session, scope, false);
            long writeFence = metadata.getLong("writeFence");
            if (writeFence >= Long.MAX_VALUE - 1) throw unreadable("writeFence");
            RequiredNoteOrigin retained = retainedOrigin(session, scope, metadata);
            if (retained != null && !retained.equals(origin)) throw originMismatch();
            var filter = byScope(scope.owner()).append("generation", scope.generation()).append("writeFence", writeFence);
            var update = new Document("$inc", new Document("writeFence", 1L));
            if (retained == null) {
                if (notes.find(session, new Document("_id.bindingVersion", scope.owner().bindingVersion())
                        .append("_id.namespace", scope.owner().namespace()).append("_id.generation", scope.generation())).first() != null)
                    throw unavailable();
                origins.insertOne(session, originDocument(scope, origin, cipher));
                filter.append("originGeneration", 0L);
                update.append("$set", new Document("originGeneration", scope.generation()));
            }
            if (scopes.updateOne(session, filter, update).getMatchedCount() != 1) throw unavailable();
            return origin;
        });
    }

    @Override
    public RequiredNoteOrigin origin(RequiredNoteScope scope) {
        requireOriginScope(scope);
        var captured = readNoteSnapshot(scope.owner());
        if (captured != null) {
            if (!scope.equals(captured.scope())) throw unavailable();
            var origin = retainedOrigin(scope, captured.metadata(), captured.origin());
            if (origin == null) throw unavailable();
            return origin;
        }
        return transactionWithInspection(session -> {
            RequiredNoteOrigin retained = retainedOrigin(session, scope, verifyScope(session, scope, false));
            if (retained == null) throw unavailable();
            return retained;
        });
    }

    private record NoteSnapshot(RequiredNoteScope scope, Document metadata, Document origin, Document operator) {}

    private NoteSnapshot readNoteSnapshot(RequiredNoteOwner owner) {
        if (retirement != null || MongoValidationClaimObservation.lacksSnapshotRead(client)) return null;
        return MongoCaptureStartupRows.readSnapshot(client, requireActive, session -> noteSnapshot(session, owner));
    }

    private NoteSnapshot noteSnapshot(ClientSession session, RequiredNoteOwner owner) {
        var stages = MongoStartConfigRead.root();
        boolean pipeline = owner.kind() == RequiredNoteOwner.Kind.PIPELINE;
        if (pipeline) stages.add(noteScopeLookup(SystemCollections.OPERATOR_GENERATIONS, "operator", owner.ownerId()));
        var id = scopeId(owner);
        stages.add(noteScopeLookup(SystemCollections.PDK_NOTE_SCOPES, "primary", id));
        stages.add(noteScopeLookup(SystemCollections.PDK_NOTE_ORIGINS, "origin", id));
        var row = MongoStartConfigRead.snapshot(database, session, stages);
        var metadata = noteScopeRow(row, "primary", id);
        var operator = pipeline ? noteScopeRow(row, "operator", owner.ownerId()) : null;
        var origin = noteScopeRow(row, "origin", id);
        if (metadata == null || pipeline && operator == null) return null;
        checkBinding(row, owner);
        if (pipeline) checkPipelineOwner(operator, owner, false);
        var scope = scopeOf(owner, metadata);
        // A missing or ambiguous join keeps the origin collection's own predicate in this snapshot.
        if (origin == null) origin = origins.find(session, byScope(owner)).first();
        return new NoteSnapshot(scope, metadata, origin, operator);
    }

    @Override
    public boolean compareAndSet(RequiredNoteScope scope, String key, long expectedRevision, byte[] bytes,
            boolean blockEarlierValue) {
        Objects.requireNonNull(key, "key");
        if (expectedRevision < 0 || (blockEarlierValue && bytes != null)) {
            throw new IllegalArgumentException("invalid required-note write condition");
        }
        byte[] captured = bytes == null ? null : bytes.clone();
        return StoreIo.call(() -> {
            try {
                return transaction(session -> {
                    SourceConfigCipher cipher = cipherForWrite(session);
                    verifyScope(session, scope, true);
                    requirePrivateUnreferenced(session, scope);
                    RequiredNoteValue current = decode(scope, key, notes.find(session, byNote(scope, key)).first());
                    if (current.revision() != expectedRevision) throw new Refused();
                    if (expectedRevision == Long.MAX_VALUE) throw unreadable("revision");
                    long next = expectedRevision + 1;
                    Document replacement = new Document("_id", noteId(scope, key))
                            .append("revision", next).append("deleted", captured == null);
                    if (captured != null) {
                        replacement.append("value", cipher.encrypt(context(scope, key, next), "pdk-notes",
                                Base64.getUrlEncoder().withoutPadding().encodeToString(captured)));
                    }
                    if (current.revision() == 0) {
                        notes.insertOne(session, replacement);
                    } else if (notes.replaceOne(session, byNote(scope, key).append("revision", expectedRevision),
                            replacement).getMatchedCount() != 1) {
                        throw new Refused();
                    }
                    if (blockEarlierValue) block(session, scope.owner(), "removed:" + key);
                    return true;
                });
            } catch (Refused refused) {
                return false;
            }
        });
    }

    @Override
    public boolean carryBlocked(RequiredNoteScope scope, String key) {
        Objects.requireNonNull(key, "key");
        return StoreIo.call(() -> transaction(session -> {
            verifyScope(session, scope, false);
            return blocked(session, scope.owner(), ALL_KEYS) || blocked(session, scope.owner(), "removed:" + key);
        }));
    }

    @Override
    public java.util.Optional<RequiredNoteOrigin> originIfPresent(RequiredNoteScope scope) {
        requireOriginScope(scope);
        var read = readNoteSnapshot(scope.owner());
        if (read != null) {
            if (!scope.equals(read.scope())) throw unavailable();
            return java.util.Optional.ofNullable(retainedOrigin(scope, read.metadata(), read.origin()));
        }
        return transactionWithInspection(session -> java.util.Optional.ofNullable(
                retainedOrigin(session, scope, verifyScope(session, scope, false))));
    }

    @Override
    public boolean localArtifactReady(RequiredNoteScope scope, RequiredNoteOrigin expected) {
        requireOriginScope(scope);
        return transactionWithInspection(session -> readyMarker(session, scope, expected));
    }

    @Override
    public void markLocalArtifactReady(RequiredNoteScope scope, RequiredNoteOrigin expected) {
        requireOriginScope(scope);
        transactionWithInspection(session -> {
            var read = readySnapshot(session, scope);
            if (readyMarker(session, scope, expected, read)) return null;
            if (read == null) {
                verifyScope(session, scope, true);
            } else {
                if (read.operator() != null) fenceNoteOwner(session, scope.owner(), read.operator());
                fencePhysicalScope(session, scope, read.metadata());
            }
            if (origins.updateOne(session, byScope(scope.owner()).append("generation", scope.generation()),
                    new Document("$set", new Document("localArtifactReady", true))).getMatchedCount() != 1)
                throw unavailable();
            return null;
        });
    }

    private boolean readyMarker(ClientSession session, RequiredNoteScope scope, RequiredNoteOrigin expected) {
        return readyMarker(session, scope, expected, readySnapshot(session, scope));
    }

    private NoteSnapshot readySnapshot(ClientSession session, RequiredNoteScope scope) {
        return retirement == null && !MongoValidationClaimObservation.lacksSnapshotRead(client)
                ? noteSnapshot(session, scope.owner()) : null;
    }

    private boolean readyMarker(ClientSession session, RequiredNoteScope scope, RequiredNoteOrigin expected, NoteSnapshot read) {
        if (read != null && !scope.equals(read.scope())) throw unavailable();
        var metadata = read == null ? verifyScope(session, scope, false) : read.metadata();
        var row = read == null ? origins.find(session, byScope(scope.owner())).first() : read.origin();
        if (!expected.equals(retainedOrigin(scope, metadata, row))) throw originMismatch();
        return localReady(row);
    }

    private static boolean localReady(Document row) {
        if (!row.containsKey("localArtifactReady")) return false;
        if (!Boolean.TRUE.equals(row.get("localArtifactReady"))) throw unreadable("localArtifactReady");
        return true;
    }

    @Override
    public RequiredNoteScope clear(RequiredNoteScope scope, boolean blockEarlierValues) {
        requireOrdinary();
        return StoreIo.call(() -> transaction(session -> {
            SourceConfigCipher cipher = cipherForWrite(session);
            Document metadata = verifyScope(session, scope, true);
            requirePrivateUnreferenced(session, scope);
            if (scope.generation() == Long.MAX_VALUE) throw unreadable("generation");
            RequiredNoteOrigin origin = scope.owner().kind() == RequiredNoteOwner.Kind.GLOBAL ? null
                    : retainedOrigin(session, scope, metadata);
            if (scope.owner().kind() != RequiredNoteOwner.Kind.GLOBAL && origin == null) throw unavailable();
            RequiredNoteScope next = new RequiredNoteScope(scope.owner(), scope.generation() + 1);
            if (origin != null) {
                Document replacement = originDocument(next, origin, cipher);
                if (readyMarker(session, scope, origin)) replacement.append("localArtifactReady", true);
                if (origins.replaceOne(session, byScope(scope.owner()).append("generation", scope.generation()),
                        replacement).getMatchedCount() != 1) throw unavailable();
            }
            if (blockEarlierValues) block(session, scope.owner(), ALL_KEYS);
            long matched = scopes.updateOne(session, byScope(scope.owner()).append("generation", scope.generation()),
                    new Document("$inc", new Document("generation", 1L))
                            .append("$set", new Document("originGeneration", origin == null ? 0L : next.generation()))).getMatchedCount();
            if (matched != 1) throw unavailable();
            return new RequiredNoteScope(scope.owner(), scope.generation() + 1);
        }));
    }

    @Override
    public long reclaimBefore(RequiredNoteScope scope) {
        requireOrdinary();
        Objects.requireNonNull(scope, "scope");
        StoreIo.run(() -> transaction(session -> {
            checkOwner(session, scope.owner(), false);
            RequiredNoteScope current = scopeOf(scope.owner(), scopes.find(session, byScope(scope.owner())).first());
            if (current.generation() < scope.generation()) throw unavailable();
            if (scope.owner().kind() == RequiredNoteOwner.Kind.PIPELINE) {
                Document metadata = scopes.find(session, byScope(scope.owner())).first();
                for (RequiredNoteCarry carry : incoming(session, scope.owner(), metadata)) {
                    if (carry.source().generation() < scope.generation()) throw referenced();
                }
            }
            return null;
        }));
        // The exact captured upper bound remains safe if another clear commits after verification.
        Document low = notePrefix(scope.owner(), Long.MIN_VALUE).append("key", new MinKey());
        Document high = notePrefix(scope.owner(), scope.generation()).append("key", new MinKey());
        return StoreIo.call(() -> {
            requireActive.run();
            return notes.deleteMany(new Document("_id", new Document("$gte", low).append("$lt", high))).getDeletedCount();
        });
    }

    @Override
    public RequiredNoteCarry prepareCarry(RequiredNoteCarry carry) {
        requireOrdinary();
        Objects.requireNonNull(carry, "carry");
        return transactionWithInspection(session -> {
            cipherForWrite(session);
            Document target = verifyScope(session, carry.shared(), true);
            List<RequiredNoteCarry> retained = outgoing(session, carry.shared().owner(), target);
            for (RequiredNoteCarry existing : retained) {
                if (carryId(existing).equals(carryId(carry))) {
                    if (!existing.equals(carry)) throw unavailable();
                    Document source = verifyCarrySource(session, existing.source(), false);
                    compatibleOrigins(session, carry.shared(), target, existing.source(), source);
                    return existing;
                }
            }
            if (blocked(session, carry.shared().owner(), ALL_KEYS)) throw unavailable();
            Document source = verifyScope(session, carry.source(), true);
            incoming(session, carry.source().owner(), source);
            compatibleOrigins(session, carry.shared(), target, carry.source(), source);
            carryRows.insertOne(session, carryDocument(carry));
            changeCount(session, carry.shared(), "outgoingCarries", carryCount(target, "outgoingCarries"), 1);
            changeCount(session, carry.source(), "incomingCarries", carryCount(source, "incomingCarries"), 1);
            return carry;
        });
    }

    @Override
    public List<RequiredNoteCarry> carries(RequiredNoteScope shared) {
        requireShared(shared);
        return transactionWithInspection(session -> {
            Document metadata = verifyScope(session, shared, false);
            return verifiedCarries(session, shared, metadata);
        });
    }

    @Override
    public SharedStartup sharedStartup(RequiredNoteScope shared) {
        requireShared(shared);
        return MongoStructureFailureScope.inspectOnFailure(client, () -> StoreIo.call(() -> {
            requireActive.run();
            var captured = decodeSharedStartup(shared, capturedStartup(null, shared.owner(), true));
            if (captured != null) {
                requireActive.run();
                return captured;
            }
            return transaction(session -> {
                Document metadata = verifyScope(session, shared, false);
                var dependencies = verifiedCarries(session, shared, metadata);
                var blocked = blocked(session, shared.owner(), ALL_KEYS);
                var origin = retainedOrigin(session, shared, metadata);
                if (origin == null) throw unavailable();
                return new SharedStartup(dependencies, blocked, origin);
            });
        }));
    }

    private SharedStartup decodeSharedStartup(RequiredNoteScope shared, Document snapshot) {
        if (!hasCapturedSharedOrigin(snapshot)) return null;
        var metadata = capturedExact(snapshot, "noteScope", scopeId(shared.owner()));
        if (metadata == null || !snapshot.getList("noteCarries", Document.class).isEmpty()) return null;
        if (!shared.equals(scopeOf(shared.owner(), metadata))) throw unavailable();
        inspectCapturedSharedOrigin(snapshot, shared.owner());
        var markers = snapshot.getList("barrier", Document.class);
        var marker = capturedExact(snapshot, "barrier", markerId(shared.owner(), ALL_KEYS));
        if (!markers.isEmpty() && marker == null) return null;
        if (marker != null && !Boolean.TRUE.equals(marker.get("blocked"))) throw unreadable("migration");
        var origin = retainedOrigin(shared, metadata, capturedExact(snapshot, "noteOrigin", scopeId(shared.owner())));
        return new SharedStartup(List.of(), marker != null, origin);
    }

    private List<RequiredNoteCarry> verifiedCarries(ClientSession session, RequiredNoteScope shared, Document metadata) {
        List<RequiredNoteCarry> retained = outgoing(session, shared.owner(), metadata);
        if (retained.stream().anyMatch(carry -> carry.shared().generation() > shared.generation())) throw unavailable();
        List<RequiredNoteCarry> current = retained.stream().filter(carry -> carry.shared().equals(shared)).toList();
        for (RequiredNoteCarry carry : current) {
            Document source = verifyCarrySource(session, carry.source(), false);
            compatibleOrigins(session, shared, metadata, carry.source(), source);
            if (!incoming(session, carry.source().owner(), source).contains(carry)) throw unavailable();
        }
        return current;
    }

    @Override
    public RequiredNoteValue readCarried(RequiredNoteCarry carry, String key) {
        Objects.requireNonNull(carry, "carry");
        Objects.requireNonNull(key, "key");
        return transactionWithInspection(session -> {
            Document metadata = verifyScope(session, carry.shared(), false);
            List<RequiredNoteCarry> retained = outgoing(session, carry.shared().owner(), metadata);
            if (!retained.contains(carry)) throw unavailable();
            if (blocked(session, carry.shared().owner(), ALL_KEYS)
                    || blocked(session, carry.shared().owner(), "removed:" + key)) return new RequiredNoteValue(0, null);
            Document source = verifyCarrySource(session, carry.source(), false);
            compatibleOrigins(session, carry.shared(), metadata, carry.source(), source);
            if (!incoming(session, carry.source().owner(), source).contains(carry)) throw unavailable();
            return decode(carry.source(), key, notes.find(session, byNote(carry.source(), key)).first());
        });
    }

    @Override
    public boolean allCarryBlocked(RequiredNoteScope shared) {
        requireShared(shared);
        return StoreIo.call(() -> transaction(session -> {
            verifyScope(session, shared, false);
            return blocked(session, shared.owner(), ALL_KEYS);
        }));
    }

    @Override
    public RequiredNoteScope retireShared(RequiredNoteScope shared) {
        requireOrdinary();
        requireShared(shared);
        return transactionWithInspection(session -> {
            cipherForWrite(session);
            Document metadata = verifyScope(session, shared, true);
            RequiredNoteOrigin origin = retainedOrigin(session, shared, metadata);
            if (origin == null) throw unavailable();
            if (shared.generation() == Long.MAX_VALUE) throw unreadable("generation");
            List<RequiredNoteCarry> retained = outgoing(session, shared.owner(), metadata);
            for (RequiredNoteCarry carry : retained) {
                if (carry.shared().generation() > shared.generation()) throw unavailable();
                Document source = verifyCarrySource(session, carry.source(), true);
                if (!incoming(session, carry.source().owner(), source).contains(carry)) throw unavailable();
                if (carryRows.deleteOne(session, new Document("_id", carryId(carry))).getDeletedCount() != 1) throw unavailable();
                changeCount(session, carry.source(), "incomingCarries", carryCount(source, "incomingCarries"), -1);
            }
            if (origin != null && origins.deleteOne(session, byScope(shared.owner())
                    .append("generation", shared.generation())).getDeletedCount() != 1) throw unavailable();
            block(session, shared.owner(), ALL_KEYS);
            long matched = scopes.updateOne(session, byScope(shared.owner()).append("generation", shared.generation())
                            .append("outgoingCarries", carryCount(metadata, "outgoingCarries")),
                    new Document("$inc", new Document("generation", 1L))
                            .append("$set", new Document("outgoingCarries", 0L).append("originGeneration", 0L))).getMatchedCount();
            if (matched != 1) throw unavailable();
            return new RequiredNoteScope(shared.owner(), shared.generation() + 1);
        });
    }

    private Document verifyCarrySource(ClientSession session, RequiredNoteScope source, boolean write) {
        checkBinding(session, source.owner());
        Document operator = operators.find(session, new Document("_id", source.owner().ownerId())).first();
        PipelineStateMapping current;
        try {
            current = MongoPipelineStateMappings.decode(source.owner().ownerId(), operator);
        } catch (TapstateException invalidMapping) {
            throw unavailable();
        }
        if (current.phase() == PipelineStateMapping.Phase.RETIRED
                || current.stateGeneration() < source.owner().stateGeneration()) throw unavailable();
        return verifyPhysicalScope(session, source, write);
    }

    @Override
    public List<RequiredNoteRetirement> retirements(io.tapstate.spi.store.PipelineIntentScope original, String operationId) {
        requireOrdinary(); Objects.requireNonNull(original, "original");
        if (operationId == null || operationId.isBlank()) throw unavailable();
        return transactionWithInspection(session -> {
            var operator = operators.find(session, new Document("_id", original.pipelineId())).first();
            var mapping = MongoPipelineStateMappings.decode(original.pipelineId(), operator);
            if (mapping.stateGeneration() != original.stateGeneration() || !operationId.equals(mapping.operationId())
                    || (mapping.phase() != PipelineStateMapping.Phase.REBUILDING && mapping.phase() != PipelineStateMapping.Phase.RETIRING)
                    || !retirementScopeMatches(original, operator)) throw unavailable();
            var entries = retirementScopeRows(session, original, operationId);
            if (entries.isEmpty()) return List.of();
            var result = new ArrayList<RequiredNoteRetirement>(entries.size());
            for (var entry : entries) {
                var fixed = new Retirement(entry.token(), operationId);
                boolean done = retiredResult(fixed, entry.metadata()) != null;
                java.util.Optional<RequiredNoteOrigin> loadedOrigin = done
                        ? java.util.Optional.empty()
                        : java.util.Optional.ofNullable(checkRetirementToken(session, fixed, entry.metadata()));
                result.add(newPreloadedRetirementHandle(fixed, done, loadedOrigin));
            }
            return List.copyOf(result);
        });
    }

    @Override
    public void completeRetirements(List<RequiredNoteRetirement> retirements) {
        requireOrdinary();
        Objects.requireNonNull(retirements, "retirements");
        if (retirements.isEmpty()) return;
        var owned = new ArrayList<PreloadedRetirementHandle>(retirements.size());
        for (var item : retirements) {
            if (item instanceof PreloadedRetirementHandle handle && handle.belongsTo(this)) {
                owned.add(handle);
            } else {
                item.completeAfterVerifiedRelease();
            }
        }
        if (owned.isEmpty()) return;
        if (owned.size() == 1 || !sharesBatchTarget(owned)) {
            for (var handle : owned) {
                handle.completeAfterVerifiedRelease();
            }
            return;
        }
        completePrivateBatch(owned);
    }

    private static boolean sharesBatchTarget(List<PreloadedRetirementHandle> handles) {
        var first = handles.getFirst().retirement();
        String ownerId = first.scope().owner().ownerId();
        String opId = first.operationId();
        for (int index = 1; index < handles.size(); index++) {
            var candidate = handles.get(index).retirement();
            if (!ownerId.equals(candidate.scope().owner().ownerId()) || !opId.equals(candidate.operationId())) {
                return false;
            }
        }
        return true;
    }
    @Override public List<io.tapstate.spi.store.RequiredNoteContext> privateContexts(io.tapstate.spi.store.PipelineIntentScope original,String operationId) {
        var tokens=privateTokens(original,operationId);
        return privateContexts(tokens.stream().map(token -> new Retirement(token,operationId)).toList());
    }
    @Override public List<io.tapstate.spi.store.RequiredNoteContext> privateContexts(io.tapstate.spi.store.CacheRecoveryStore.FullPreparation confirmation) {
        requireOrdinary();
        var permission = recoveryPermission(confirmation);
        var tokens = transactionWithInspection(session -> {
            permission.require(session,client,database);
            var original = permission.recovery().previousScope();
            if (original == null) {
                requireEmptyAuthoringReservations(session,permission.recovery().targetScope());
                return List.<RequiredNoteScope>of();
            }
            return retirementScopes(session,original,permission.operationId());
        });
        return privateContexts(tokens.stream().map(token -> new Retirement(token,permission.operationId(),permission)).toList());
    }
    private void requireEmptyAuthoringReservations(ClientSession session,io.tapstate.spi.store.PipelineIntentScope target) {
        // Authoring reserves logical namespaces before any execution. Validate only empty reservations;
        // the target owner is used for shape checks and never returned as an invented predecessor.
        Document cluster = null;
        try(var rows=scopes.find(session,new Document("_id.bindingVersion",target.bindingVersion())
                .append("ownerKind","PIPELINE").append("ownerId",target.pipelineId())).iterator()) {
            while(rows.hasNext()) {
                var metadata=rows.next();
                if(!(metadata.get("_id") instanceof Document id) || !(id.get("namespace") instanceof String namespace))throw unavailable();
                RequiredNoteOwner owner;
                try {owner=new RequiredNoteOwner(target.bindingVersion(),namespace,RequiredNoteOwner.Kind.PIPELINE,target.pipelineId(),target.stateGeneration());}
                catch(IllegalArgumentException corrupt){throw unavailable();}
                if (cluster == null) cluster = identity.find(session, new Document("_id", "cluster")).first();
                checkBinding(cluster,owner);var token=scopeOf(owner,metadata);
                if(token.generation()!=1 || !Long.valueOf(0).equals(metadata.get("originGeneration")) || metadata.containsKey("lastRetirement")
                        || !Long.valueOf(0).equals(metadata.get("incomingCarries")) || !Long.valueOf(0).equals(metadata.get("outgoingCarries")))throw unavailable();
                refuseRetainedFacts(session,owner);
            }
        }
        var namespace=java.util.regex.Pattern.compile("^pdk\\.state\\."+java.util.regex.Pattern.quote(target.pipelineId())+"\\.");
        var filter=new Document("_id.bindingVersion",target.bindingVersion()).append("_id.namespace",namespace);
        for(var table:List.of(notes,origins,migrations))if(table.find(session,filter).projection(new Document("_id",1)).first()!=null)throw unavailable();
        if(carryRows.find(session,new Document("$or",List.of(
                new Document("_id.sourceBindingVersion",target.bindingVersion()).append("_id.sourceNamespace",namespace),
                new Document("_id.sharedBindingVersion",target.bindingVersion()).append("_id.sharedNamespace",namespace))))
                .projection(new Document("_id",1)).first()!=null)throw unavailable();
    }
    private List<io.tapstate.spi.store.RequiredNoteContext> privateContexts(List<Retirement> tokens) {
        return transactionWithInspection(session -> {
            var result=new ArrayList<io.tapstate.spi.store.RequiredNoteContext>();
            for(var fixed:tokens) {
                checkRetiringOwner(session,fixed,false);result.add(inspectContext(session,fixed));
            }
            return List.copyOf(result);
        });
    }
    private io.tapstate.spi.store.RequiredNoteContext inspectContext(ClientSession session,Retirement fixed) {
        var token=fixed.scope();var metadata=scopes.find(session,byScope(token.owner())).first();
        if(retiredResult(fixed,metadata)!=null)return new io.tapstate.spi.store.RequiredNoteContext(token,java.util.Optional.empty(),true);
        metadata=verifyPhysicalScope(session,token,false);var origin=retainedOrigin(session,token,metadata);
        if(origin==null && notes.find(session,new Document("_id.bindingVersion",token.owner().bindingVersion()).append("_id.namespace",token.owner().namespace())).first()!=null)throw unavailable();
        return new io.tapstate.spi.store.RequiredNoteContext(token,java.util.Optional.ofNullable(origin),false);
    }
    /** The native recovery store has checked the current summary in this same CONFIG snapshot. */
    List<io.tapstate.spi.store.RequiredNoteContext> inspectRecoveryContexts(ClientSession session,io.tapstate.spi.store.PipelineCacheRecovery summary,String operation) {
        requireOrdinary();requireActive.run();
        if(summary.previousScope()==null){requireEmptyAuthoringReservations(session,summary.targetScope());return List.of();}
        return retirementScopes(session,summary.previousScope(),operation).stream().map(token -> inspectContext(session,new Retirement(token,operation))).toList();
    }
    void requireRecoveryRetirable(ClientSession session,RequiredNoteScope original) {
        requireOrdinary();checkBinding(session,original.owner());verifyPhysicalScope(session,original,false);requirePrivateUnreferenced(session,original);
    }
    void captureSharedOrigin(List<Document> stages, RequiredNoteOwner owner) {
        capturedLookup(stages, SystemCollections.PDK_NOTE_SCOPES, "noteScope", byScope(owner));
        capturedLookup(stages, SystemCollections.PDK_NOTE_ORIGINS, "noteOrigin", byScope(owner));
        capturedLookup(stages, SystemCollections.PDK_NOTE_CARRIES, "noteCarries",
                new Document("_id.sharedBindingVersion", owner.bindingVersion()).append("_id.sharedNamespace", owner.namespace()));
    }

    private Document capturedStartup(ClientSession session, RequiredNoteOwner owner, boolean barrier) {
        if (retirement != null || MongoValidationClaimObservation.lacksSnapshotRead(client)) return null;
        var stages = new ArrayList<Document>();
        stages.add(new Document("$match", new Document("_id", "cluster")));
        captureSharedOrigin(stages, owner);
        if (barrier) capturedLookup(stages, SystemCollections.PDK_NOTE_MIGRATIONS, "barrier",
                new Document("_id", markerId(owner, ALL_KEYS)));
        var snapshot = session == null ? MongoStartConfigRead.snapshot(database, stages) : identity.aggregate(session, stages).first();
        return snapshot != null && "cluster".equals(snapshot.get("_id")) ? snapshot : null;
    }

    private static Document capturedExact(Document snapshot, String slot, Object expected) {
        if (snapshot == null || !(snapshot.get(slot) instanceof List<?> rows) || rows.size() != 1
                || !(rows.getFirst() instanceof Document wrapper) || !(wrapper.get("value") instanceof Document value)) return null;
        Object actual = value.get("_id");
        if (expected instanceof Document id) {
            if (!(actual instanceof Document found) || !new ArrayList<>(id.keySet()).equals(new ArrayList<>(found.keySet()))
                    || !id.equals(found)) return null;
        } else if (!expected.equals(actual)) return null;
        return value;
    }

    private static void capturedLookup(List<Document> stages, SystemCollections table, String field, Document filter) {
        var bytes = new Document("$bsonSize", "$$ROOT");
        var projection = new Document("_id", 0).append("value", new Document("$cond",
                List.of(new Document("$lte", List.of(bytes, 64 * 1024)), "$$ROOT", false)));
        stages.add(new Document("$lookup", new Document("from", table.collectionName()).append("as", field)
                .append("pipeline", List.of(new Document("$match", filter), new Document("$limit", 17),
                        new Document("$project", projection)))));
    }

    boolean hasCapturedSharedOrigin(Document snapshot) {
        if (snapshot == null) return false;
        for (String field : List.of("noteScope", "noteOrigin", "noteCarries")) {
            var rows = snapshot.getList(field, Document.class);
            if (rows == null || rows.size() > 16 || rows.stream().anyMatch(row -> !(row.get("value") instanceof Document)))
                return false;
        }
        return snapshot.getList("noteScope", Document.class).size() == 1
                && snapshot.getList("noteOrigin", Document.class).size() == 1;
    }

    void inspectCapturedSharedOrigin(Document snapshot, RequiredNoteOwner owner) {
        requireOrdinary();
        requireActive.run();
        checkBinding(snapshot, owner);
        var metadata = snapshot.getList("noteScope", Document.class).getFirst().get("value", Document.class);
        var origin = snapshot.getList("noteOrigin", Document.class).getFirst().get("value", Document.class);
        if (!scopeId(owner).equals(metadata.get("_id")) || !scopeId(owner).equals(origin.get("_id"))) throw unavailable();
        var token = scopeOf(owner, metadata);
        retainedOrigin(token, metadata, origin);
        var seen = new HashSet<Document>();
        for (var captured : snapshot.getList("noteCarries", Document.class)) {
            var row = captured.get("value", Document.class);
            var carry = decodeCarry(row);
            var endpoint = carry.shared().owner();
            if (endpoint.bindingVersion() != owner.bindingVersion() || !endpoint.namespace().equals(owner.namespace())
                    || endpoint.kind() != owner.kind() || !endpoint.ownerId().equals(owner.ownerId())
                    || !seen.add(carryId(carry))) throw unavailable();
        }
        if (carryCount(metadata, "outgoingCarries") != seen.size()) throw unreadable("carryCount");
    }

    java.util.Optional<RequiredNoteOrigin> inspectSharedOrigin(ClientSession session,RequiredNoteOwner owner,boolean known) {
        requireOrdinary();checkBinding(session,owner);
        if(owner.kind()!=RequiredNoteOwner.Kind.CHAIN)throw unavailable();
        var metadata=scopes.find(session,byScope(owner)).first();
        if(!known){if(metadata!=null)throw unavailable();refuseRetainedFacts(session,owner);return java.util.Optional.empty();}
        var token=scopeOf(owner,metadata);var origin=retainedOrigin(session,token,metadata);
        outgoing(session,owner,metadata);
        if(origin!=null)return java.util.Optional.of(origin);
        if(token.generation()!=MongoCaptureCancellation.next(session, database, owner) || !Long.valueOf(0).equals(metadata.get("outgoingCarries")))throw unavailable();
        refuseRetainedFacts(session,owner);return java.util.Optional.empty();
    }
    private List<RequiredNoteScope> privateTokens(io.tapstate.spi.store.PipelineIntentScope original,String operationId) {
        requireOrdinary();Objects.requireNonNull(original,"original");if(operationId==null || operationId.isBlank())throw unavailable();
        return transactionWithInspection(session -> {
            var row = operators.find(session, new Document("_id", original.pipelineId())).first();
            var mapping = MongoPipelineStateMappings.decode(original.pipelineId(), row);
            if (mapping.stateGeneration() != original.stateGeneration() || !operationId.equals(mapping.operationId())
                    || (mapping.phase() != PipelineStateMapping.Phase.REBUILDING && mapping.phase() != PipelineStateMapping.Phase.RETIRING)
                    || !retirementScopeMatches(original,row)) throw unavailable();
            return retirementScopes(session,original,operationId);
        });
    }

    private boolean retirementScopeMatches(io.tapstate.spi.store.PipelineIntentScope original,Document row) {
        var prepared=MongoPipelinePreparationFacts.decode(original.pipelineId(),row,original.clusterId());
        if(prepared.phase()!=io.tapstate.spi.store.PipelinePreparation.Phase.UNASSIGNED)return original.equals(prepared.scope());
        return row.containsKey("retirement") && original.equals(MongoPipelineRetirementFacts.read(row).request().scope());
    }

    private record RetirementScopeRow(RequiredNoteScope token, Document metadata) {}

    /** Called only from the original CONFIG lifecycle transaction, before or during its phase transition. */
    List<RequiredNoteScope> retirementScopes(ClientSession session, io.tapstate.spi.store.PipelineIntentScope original, String operationId) {
        return retirementScopeRows(session, original, operationId).stream().map(RetirementScopeRow::token).toList();
    }

    private List<RetirementScopeRow> retirementScopeRows(ClientSession session, io.tapstate.spi.store.PipelineIntentScope original, String operationId) {
        requireOrdinary(); requireActive.run();
        var result = new ArrayList<RetirementScopeRow>();
        Document cluster = null;
        try (var rows = scopes.find(session, new Document("_id.bindingVersion", original.bindingVersion())
                .append("ownerKind", "PIPELINE").append("ownerId", original.pipelineId())).iterator()) {
            while (rows.hasNext()) {
                var metadata = rows.next();
                if (!(metadata.get("_id") instanceof Document id) || !(id.get("namespace") instanceof String namespace)) throw unavailable();
                RequiredNoteOwner owner;
                try { owner = new RequiredNoteOwner(original.bindingVersion(), namespace, RequiredNoteOwner.Kind.PIPELINE,
                        original.pipelineId(), original.stateGeneration()); }
                catch (IllegalArgumentException invalid) { throw unavailable(); }
                if (cluster == null) cluster = identity.find(session, new Document("_id", "cluster")).first();
                var token = scopeOf(owner, metadata); checkBinding(cluster, owner);
                if (metadata.get("lastRetirement") instanceof Document retired && operationId.equals(retired.get(OPERATION_ID))) {
                    if (!Long.valueOf(original.stateGeneration()).equals(retired.get("stateGeneration"))) throw unavailable();
                    token = new RequiredNoteScope(owner, retired.getLong(FROM_GENERATION));
                }
                result.add(new RetirementScopeRow(token, metadata));
            }
        }
        return List.copyOf(result);
    }

    void requireRetiredScopes(ClientSession session, io.tapstate.spi.store.PipelineRetirementPreparation original,
            List<RequiredNoteScope> tokens) {
        requireRetiredScopes(session, original, tokens, null);
    }

    void requireRetiredScopes(ClientSession session, io.tapstate.spi.store.PipelineRetirementPreparation original,
            List<RequiredNoteScope> tokens, Document operatorRow) {
        var request = original.request();
        if (tokens.size() != original.privateScopesCount() || !MongoPipelineRetirementFacts.notesHash(tokens).equals(original.privateScopesHash())) throw unavailable();
        if (tokens.isEmpty()) return;
        Document cluster = identity.find(session, new Document("_id", "cluster")).first();
        Document operator = operatorRow != null ? operatorRow
                : operators.find(session, new Document("_id", request.scope().pipelineId())).first();
        if (tokens.size() == 1) {
            requireRetiredSingleScope(session, request.operationId(), tokens.getFirst(), cluster, operator);
            return;
        }
        requireRetiredScopesBatch(session, request.operationId(), tokens, cluster, operator);
    }

    private void requireRetiredSingleScope(ClientSession session, String operationId, RequiredNoteScope token,
            Document cluster, Document operator) {
        var fixed = new Retirement(token, operationId);
        checkRetiringOwner(session, fixed, false, cluster, operator);
        var metadata = scopes.find(session, byScope(token.owner())).first();
        if (retiredResult(fixed, metadata) == null || !Long.valueOf(0).equals(metadata.get("originGeneration"))
                || !incoming(session, token.owner(), metadata).isEmpty() || origins.find(session, byScope(token.owner())).first() != null
                || notes.find(session, new Document("_id.bindingVersion", token.owner().bindingVersion())
                        .append("_id.namespace", token.owner().namespace())).first() != null) {
            throw unavailable();
        }
    }

    private static final int BATCH_IN_CHUNK_SIZE = 128;

    private void requireRetiredScopesBatch(ClientSession session, String operationId, List<RequiredNoteScope> tokens,
            Document cluster, Document operator) {
        var ids = new ArrayList<Document>(tokens.size());
        var namespaces = new ArrayList<String>(tokens.size());
        long bindingVersion = tokens.getFirst().owner().bindingVersion();
        for (var token : tokens) {
            checkRetiringOwner(session, new Retirement(token, operationId), false, cluster, operator);
            ids.add(scopeId(token.owner()));
            namespaces.add(token.owner().namespace());
        }
        var byId = loadScopesByIds(session, ids);
        for (var token : tokens) {
            var metadata = byId.get(scopeId(token.owner()));
            if (retiredResult(new Retirement(token, operationId), metadata) == null
                    || !Long.valueOf(0).equals(metadata.get("originGeneration"))
                    || carryCount(metadata, "incomingCarries") != 0L) {
                throw unavailable();
            }
        }
        if (anyMatchingInChunks(session, carryRows, "_id.sourceNamespace", namespaces,
                        new Document("_id.sourceBindingVersion", bindingVersion))
                || anyMatchingInChunks(session, origins, "_id", ids, new Document())
                || anyMatchingInChunks(session, notes, "_id.namespace", namespaces,
                        new Document("_id.bindingVersion", bindingVersion))) {
            throw unavailable();
        }
    }

    private Map<Document, Document> loadScopesByIds(ClientSession session, List<Document> ids) {
        var byId = new java.util.HashMap<Document, Document>(ids.size());
        for (int start = 0; start < ids.size(); start += BATCH_IN_CHUNK_SIZE) {
            var chunk = ids.subList(start, Math.min(ids.size(), start + BATCH_IN_CHUNK_SIZE));
            for (var row : scopes.find(session, new Document("_id", new Document("$in", chunk)))) {
                byId.put(row.get("_id", Document.class), row);
            }
        }
        return byId;
    }

    private static boolean anyMatchingInChunks(ClientSession session, MongoCollection<Document> collection,
            String field, List<?> values, Document extraFilter) {
        for (int start = 0; start < values.size(); start += BATCH_IN_CHUNK_SIZE) {
            var chunk = values.subList(start, Math.min(values.size(), start + BATCH_IN_CHUNK_SIZE));
            var filter = new Document(extraFilter).append(field, new Document("$in", chunk));
            if (collection.find(session, filter).projection(new Document("_id", 1)).first() != null) {
                return true;
            }
        }
        return false;
    }

    @Override
    public RequiredNoteRetirement retirement(RequiredNoteScope original, String operationId) {
        requireOrdinary(); Objects.requireNonNull(original, "original");
        if (original.owner().kind() != RequiredNoteOwner.Kind.PIPELINE || operationId == null || operationId.isBlank()) throw unavailable();
        return retirement(new Retirement(original, operationId));
    }
    @Override public RequiredNoteRetirement retirement(RequiredNoteScope original, io.tapstate.spi.store.CacheRecoveryStore.FullPreparation confirmation) {
        requireOrdinary();Objects.requireNonNull(original,"original");
        var permission=recoveryPermission(confirmation);
        return retirement(new Retirement(original,permission.operationId(),permission));
    }
    private MongoCacheRecoveryStore.Permission recoveryPermission(io.tapstate.spi.store.CacheRecoveryStore.FullPreparation confirmation) {
        if (!(confirmation instanceof MongoCacheRecoveryStore.Permission permission)) throw unavailable();
        return permission;
    }
    private RequiredNoteRetirement retirement(Retirement fixed) {
        var original = fixed.scope();
        transactionWithInspection(session -> {
            checkRetiringOwner(session, fixed, false);
            Document metadata = scopes.find(session, byScope(original.owner())).first();
            if (retiredResult(fixed, metadata) == null) checkRetirementToken(session, fixed, metadata);
            return null;
        });
        return newRetirementHandle(fixed);
    }

    private RequiredNoteRetirement newRetirementHandle(Retirement fixed) {
        var original = fixed.scope();
        var operationId = fixed.operationId();
        var view = new MongoRequiredNoteStore(this, () -> {}, fixed);
        return new RequiredNoteRetirement() {
            @Override public boolean completed() {
                return transaction(session -> {
                    checkRetiringOwner(session, fixed, false);
                    return retiredResult(fixed, scopes.find(session, byScope(original.owner())).first()) != null;
                });
            }
            @Override public RequiredNoteScope scope() { return original; }
            @Override public String operationId() { return operationId; }
            @Override public RequiredNoteStore notes() { return view; }
            @Override public java.util.Optional<RequiredNoteOrigin> origin() {
                return view.transactionWithInspection(session -> {
                    view.checkRetiringOwner(session, fixed, false);
                    return java.util.Optional.ofNullable(view.retainedOrigin(session, original, view.verifyPhysicalScope(session, original, false)));
                });
            }
            @Override public RequiredNoteScope completeAfterVerifiedRelease() { return completePrivate(fixed); }
        };
    }

    private RequiredNoteRetirement newPreloadedRetirementHandle(Retirement fixed, boolean initialCompleted,
            java.util.Optional<RequiredNoteOrigin> initialOrigin) {
        var view = new MongoRequiredNoteStore(this, () -> {}, fixed);
        return new PreloadedRetirementHandle(this, fixed, view, initialCompleted, initialOrigin);
    }

    private static final class PreloadedRetirementHandle implements RequiredNoteRetirement {
        private final MongoRequiredNoteStore ownerStore;
        private final Retirement fixed;
        private final MongoRequiredNoteStore view;
        private final java.util.concurrent.atomic.AtomicBoolean done;
        private final java.util.Optional<RequiredNoteOrigin> preloadedOrigin;

        PreloadedRetirementHandle(MongoRequiredNoteStore ownerStore, Retirement fixed, MongoRequiredNoteStore view,
                boolean initialCompleted, java.util.Optional<RequiredNoteOrigin> preloadedOrigin) {
            this.ownerStore = ownerStore;
            this.fixed = fixed;
            this.view = view;
            this.done = new java.util.concurrent.atomic.AtomicBoolean(initialCompleted);
            this.preloadedOrigin = preloadedOrigin;
        }

        boolean belongsTo(MongoRequiredNoteStore candidate) {
            return ownerStore.client == candidate.client && ownerStore.database.getName().equals(candidate.database.getName());
        }

        void requireOwnerActive() { ownerStore.requireActive.run(); }

        Retirement retirement() { return fixed; }

        void markCompleted() { done.set(true); }

        @Override public boolean completed() { return done.get(); }
        @Override public RequiredNoteScope scope() { return fixed.scope(); }
        @Override public String operationId() { return fixed.operationId(); }
        @Override public RequiredNoteStore notes() { return view; }
        @Override public java.util.Optional<RequiredNoteOrigin> origin() { return preloadedOrigin; }
        @Override public RequiredNoteScope completeAfterVerifiedRelease() {
            var next = ownerStore.completePrivate(fixed);
            done.set(true);
            return next;
        }
    }

    private void completePrivateBatch(List<PreloadedRetirementHandle> handles) {
        transactionWithInspection(session -> {
            retireBatchInTransaction(session, handles);
            return null;
        });
        for (var handle : handles) {
            handle.markCompleted();
        }
    }

    private void retireBatchInTransaction(ClientSession session, List<PreloadedRetirementHandle> handles) {
        requireBatchHandlesActive(handles);
        var firstFixed = handles.getFirst().retirement();
        var firstOwner = firstFixed.scope().owner();
        Document cluster = identity.find(session, new Document("_id", "cluster")).first();
        Document operator = operators.find(session, new Document("_id", firstOwner.ownerId())).first();
        var uniqueIds = new LinkedHashSet<Document>(handles.size());
        for (var handle : handles) {
            uniqueIds.add(scopeId(handle.retirement().scope().owner()));
        }
        var metadataById = loadScopesByIds(session, new ArrayList<>(uniqueIds));
        var mutated = new HashSet<Document>();
        boolean fencedOwner = false;
        boolean verifiedKey = false;
        for (var handle : handles) {
            var fixed = handle.retirement();
            Document id = scopeId(fixed.scope().owner());
            Document metadata = loadBatchMetadata(session, metadataById, mutated, fixed, id);
            checkRetiringOwner(session, fixed, false, cluster, operator);
            if (retiredResult(fixed, metadata) != null) continue;
            if (!verifiedKey) {
                verifyKeyForRetirement(session);
                verifiedKey = true;
            }
            checkRetirementToken(session, fixed, metadata);
            if (!fencedOwner) {
                checkRetiringOwner(session, fixed, true, cluster, operator);
                fencedOwner = true;
            }
            retireScopeDocumentInTransaction(session, fixed, metadata);
            mutated.add(id);
        }
        requireBatchHandlesActive(handles);
    }

    private Document loadBatchMetadata(ClientSession session, Map<Document, Document> metadataById,
            Set<Document> mutated, Retirement fixed, Document id) {
        return mutated.contains(id)
                ? scopes.find(session, byScope(fixed.scope().owner())).first()
                : metadataById.get(id);
    }

    private static void requireBatchHandlesActive(List<PreloadedRetirementHandle> handles) {
        for (var handle : handles) {
            handle.requireOwnerActive();
        }
    }

    /** The completed result is checked before trying to reuse the now-retired private token. */
    private RequiredNoteScope completePrivate(Retirement fixed) {
        return transactionWithInspection(session -> {
            var owner = fixed.scope().owner();
            Document cluster = identity.find(session, new Document("_id", "cluster")).first();
            Document operator = operators.find(session, new Document("_id", owner.ownerId())).first();
            checkRetiringOwner(session, fixed, false, cluster, operator);
            var original = fixed.scope();
            Document metadata = scopes.find(session, byScope(original.owner())).first();
            RequiredNoteScope completed = retiredResult(fixed, metadata);
            if (completed != null) return completed;
            verifyKeyForRetirement(session);
            checkRetirementToken(session, fixed, metadata);
            checkRetiringOwner(session, fixed, true, cluster, operator);
            return retireScopeDocumentInTransaction(session, fixed, metadata);
        });
    }

    private RequiredNoteScope retireScopeDocumentInTransaction(ClientSession session, Retirement fixed, Document metadata) {
        var original = fixed.scope();
        if (original.generation() >= Long.MAX_VALUE - 1) throw unreadable("generation");
        RequiredNoteScope observed = scopeOf(original.owner(), metadata);
        if (observed.generation() != original.generation()) throw unavailable();
        if (metadata.getLong("writeFence") >= Long.MAX_VALUE - 1) throw unreadable("writeFence");
        long next = original.generation() + 1;
        Document result = new Document(OPERATION_ID, fixed.operationId())
                .append("stateGeneration", original.owner().stateGeneration())
                .append(FROM_GENERATION, original.generation()).append("toGeneration", next);
        Document low = notePrefix(original.owner(), Long.MIN_VALUE).append("key", new MinKey());
        Document high = notePrefix(original.owner(), next).append("key", new MinKey());
        notes.deleteMany(session, new Document("_id", new Document("$gte", low).append("$lt", high)));
        origins.deleteOne(session, byScope(original.owner()).append("generation", original.generation()));
        if (scopes.updateOne(session, byScope(original.owner()).append("generation", original.generation()),
                new Document("$set", new Document("generation", next).append("originGeneration", 0L)
                        .append("lastRetirement", result))
                        .append("$inc", new Document("writeFence", 1L))).getMatchedCount() != 1) throw unavailable();
        return new RequiredNoteScope(original.owner(), next);
    }

    private RequiredNoteScope retiredResult(Retirement fixed, Document metadata) {
        var original = fixed.scope(); scopeOf(original.owner(), metadata);
        if (metadata.get("lastRetirement") instanceof Document result && fixed.operationId().equals(result.get("operationId"))) {
            if (!Long.valueOf(original.owner().stateGeneration()).equals(result.get("stateGeneration"))
                    || !Long.valueOf(original.generation()).equals(result.get("fromGeneration"))) throw unavailable();
            return new RequiredNoteScope(original.owner(), result.getLong("toGeneration"));
        }
        return null;
    }

    private void requireOrdinary() { if (retirement != null) throw unavailable(); }

    private void checkRetirementToken(ClientSession session, Retirement fixed) {
        checkRetirementToken(session, fixed, null);
    }

    private RequiredNoteOrigin checkRetirementToken(ClientSession session, Retirement fixed, Document loadedMetadata) {
        Document metadata = loadedMetadata != null ? loadedMetadata : scopes.find(session, byScope(fixed.scope().owner())).first();
        if (!fixed.scope().equals(scopeOf(fixed.scope().owner(), metadata))) throw unavailable();
        if (fixed.scope().owner().kind() == RequiredNoteOwner.Kind.PIPELINE
                && !incoming(session, fixed.scope().owner(), metadata).isEmpty()) throw referenced();
        RequiredNoteOrigin origin = retainedOrigin(session, fixed.scope(), metadata);
        if (origin == null && notes.find(session, new Document("_id.bindingVersion", fixed.scope().owner().bindingVersion())
                .append("_id.namespace", fixed.scope().owner().namespace())).projection(new Document("_id", 1)).first() != null)
            throw unavailable();
        return origin;
    }

    /** Every retirement mutation, including GLOBAL writes, competes with completion on this exact row. */
    private void checkRetiringOwner(ClientSession session, Retirement fixed, boolean write) {
        var owner = fixed.scope().owner();
        Document cluster = identity.find(session, new Document("_id", "cluster")).first();
        Document operator = operators.find(session, new Document("_id", owner.ownerId())).first();
        checkRetiringOwner(session, fixed, write, cluster, operator);
    }

    private void checkRetiringOwner(ClientSession session, Retirement fixed, boolean write, Document cluster, Document operator) {
        var owner = fixed.scope().owner();
        checkBinding(cluster, owner);
        PipelineStateMapping mapping = MongoPipelineStateMappings.decode(owner.ownerId(), operator);
        if (fixed.recovery()!=null) {
            var permission=fixed.recovery();permission.require(session,client,database);
            var previous=permission.recovery().previousScope();
            if (previous==null || owner.kind()!=RequiredNoteOwner.Kind.PIPELINE || !owner.ownerId().equals(previous.pipelineId())
                    || owner.bindingVersion()!=previous.bindingVersion() || owner.stateGeneration()!=previous.stateGeneration()
                    || !permission.operationId().equals(fixed.operationId())) throw unavailable();
            if (write) permission.fence(session,client,database);
        } else if (mapping.stateGeneration() != owner.stateGeneration()
                || (mapping.phase() != PipelineStateMapping.Phase.REBUILDING && mapping.phase() != PipelineStateMapping.Phase.RETIRING)
                || !fixed.operationId().equals(mapping.operationId())) throw unavailable();
        if (write) {
            long fence = operator.getLong("noteWriteFence"); if (fence >= Long.MAX_VALUE - 1) throw unreadable("noteWriteFence");
            if (operators.updateOne(session, new Document("_id", owner.ownerId()).append("stateGeneration", mapping.stateGeneration())
                            .append("phase", mapping.phase().name()).append("operationId", fixed.operationId()).append("noteWriteFence", fence),
                    new Document("$inc", new Document("noteWriteFence", 1L))).getMatchedCount() != 1) throw unavailable();
        }
    }

    private void requirePrivateUnreferenced(ClientSession session, RequiredNoteScope scope) {
        if (scope.owner().kind() != RequiredNoteOwner.Kind.PIPELINE) return;
        Document metadata = scopes.find(session, byScope(scope.owner())).first();
        if (!incoming(session, scope.owner(), metadata).isEmpty()) throw referenced();
    }

    private List<RequiredNoteCarry> outgoing(ClientSession session, RequiredNoteOwner owner, Document metadata) {
        return dependencies(session, new Document("_id.sharedBindingVersion", owner.bindingVersion())
                .append("_id.sharedNamespace", owner.namespace()), metadata, "outgoingCarries", owner, true);
    }

    private List<RequiredNoteCarry> incoming(ClientSession session, RequiredNoteOwner owner, Document metadata) {
        return dependencies(session, new Document("_id.sourceBindingVersion", owner.bindingVersion())
                .append("_id.sourceNamespace", owner.namespace()), metadata, "incomingCarries", owner, false);
    }

    private List<RequiredNoteCarry> dependencies(ClientSession session, Document filter, Document metadata,
            String countField, RequiredNoteOwner owner, boolean target) {
        scopeOf(owner, metadata);
        List<RequiredNoteCarry> result = new ArrayList<>();
        try (var cursor = carryRows.find(session, filter).iterator()) {
            while (cursor.hasNext()) {
                RequiredNoteCarry carry = decodeCarry(cursor.next());
                RequiredNoteOwner endpoint = (target ? carry.shared() : carry.source()).owner();
                if (endpoint.bindingVersion() != owner.bindingVersion() || !endpoint.namespace().equals(owner.namespace())
                        || endpoint.kind() != owner.kind() || !endpoint.ownerId().equals(owner.ownerId())) throw unavailable();
                result.add(carry);
            }
        }
        if (carryCount(metadata, countField) != result.size() || new HashSet<>(result.stream().map(MongoRequiredNoteStore::carryId).toList()).size() != result.size()) {
            throw unreadable("carryCount");
        }
        return List.copyOf(result);
    }

    private void changeCount(ClientSession session, RequiredNoteScope scope, String field, long expected, int delta) {
        if ((delta == 1 && expected == Long.MAX_VALUE - 1) || expected + delta < 0) throw unreadable("carryCount");
        if (scopes.updateOne(session, byScope(scope.owner()).append("generation", scope.generation()).append(field, expected),
                new Document("$inc", new Document(field, (long) delta))).getMatchedCount() != 1) throw unavailable();
    }

    private static long carryCount(Document document, String field) {
        if (document == null || !(document.get(field) instanceof Long count) || count < 0 || count == Long.MAX_VALUE) {
            throw unreadable("carryCount");
        }
        return count;
    }

    private static void requireShared(RequiredNoteScope scope) {
        Objects.requireNonNull(scope, "scope");
        if (scope.owner().kind() != RequiredNoteOwner.Kind.CHAIN) throw new IllegalArgumentException("a shared chain scope is required");
    }

    private static Document carryId(RequiredNoteCarry carry) {
        return new Document("sharedBindingVersion", carry.shared().owner().bindingVersion())
                .append("sharedNamespace", carry.shared().owner().namespace()).append("sharedGeneration", carry.shared().generation())
                .append("sourceBindingVersion", carry.source().owner().bindingVersion())
                .append("sourceNamespace", carry.source().owner().namespace()).append("sourceGeneration", carry.source().generation());
    }

    private static Document carryDocument(RequiredNoteCarry carry) {
        return new Document("_id", carryId(carry)).append("sharedOwnerId", carry.shared().owner().ownerId())
                .append("sourceOwnerId", carry.source().owner().ownerId()).append("sourceStateGeneration", carry.source().owner().stateGeneration());
    }

    private static RequiredNoteCarry decodeCarry(Document document) {
        try {
            Document id = document.get("_id", Document.class);
            var shared = new RequiredNoteScope(new RequiredNoteOwner(id.getLong("sharedBindingVersion"), id.getString("sharedNamespace"),
                    RequiredNoteOwner.Kind.CHAIN, document.getString("sharedOwnerId"), 0), id.getLong("sharedGeneration"));
            var source = new RequiredNoteScope(new RequiredNoteOwner(id.getLong("sourceBindingVersion"), id.getString("sourceNamespace"),
                    RequiredNoteOwner.Kind.PIPELINE, document.getString("sourceOwnerId"), document.getLong("sourceStateGeneration")), id.getLong("sourceGeneration"));
            return new RequiredNoteCarry(shared, source);
        } catch (NullPointerException | IllegalArgumentException | ClassCastException invalid) {
            throw unreadable("carry");
        }
    }

    private RequiredNoteOrigin retainedOrigin(ClientSession session, RequiredNoteScope scope, Document metadata) {
        scopeOf(scope.owner(), metadata);
        return retainedOrigin(scope, metadata, origins.find(session, byScope(scope.owner())).first());
    }

    private RequiredNoteOrigin retainedOrigin(RequiredNoteScope scope, Document metadata, Document stored) {
        if (Long.valueOf(0).equals(metadata.get("originGeneration"))) {
            if (stored != null) throw unreadable("origin");
            return null;
        }
        if (stored == null || !Long.valueOf(scope.generation()).equals(stored.get("generation"))
                || !(stored.get("value") instanceof String value)) throw unreadable("origin");
        return decodeOrigin(originContext(scope), value);
    }

    /** Reads every retained origin, including old generations held for recovery or note carry. */
    void addRetainedArtifactHashes(ClientSession session, java.util.Set<String> retained) {
        origins.find(session).forEach(row -> {
            if (!(row.get("_id") instanceof Document id)
                    || !(id.get("bindingVersion") instanceof Long bindingVersion)
                    || !(id.get("namespace") instanceof String namespace)
                    || !(row.get("generation") instanceof Long generation)
                    || !(row.get("value") instanceof String value)) throw unreadable("origin");
            retained.add(decodeOrigin(originContext(bindingVersion, namespace, generation), value).artifactHash());
        });
    }

    private RequiredNoteOrigin decodeOrigin(String context, String value) {
        try {
            Object parsed = JsonReader.parse(ciphers.current().decrypt(context, "pdk-note-origin", value));
            if (!(parsed instanceof Map<?, ?> tree) || !Long.valueOf(1).equals(tree.get("version"))) throw unreadable("origin");
            return new RequiredNoteOrigin((String) tree.get("connectorId"), (String) tree.get("artifactHash"),
                    Base64.getUrlDecoder().decode((String) tree.get("settings")));
        } catch (NullPointerException | IllegalArgumentException | ClassCastException invalid) {
            throw unreadable("origin");
        } catch (TapstateException invalid) {
            if (invalid.code() != IoError.DOCUMENT_UNREADABLE) throw invalid;
            throw unreadable("origin");
        }
    }

    private static Document originDocument(RequiredNoteScope scope, RequiredNoteOrigin origin, SourceConfigCipher cipher) {
        String body = JsonWriter.write(Map.of("version", 1, "connectorId", origin.connectorId(), "artifactHash", origin.artifactHash(),
                "settings", Base64.getUrlEncoder().withoutPadding().encodeToString(origin.settings())));
        return new Document("_id", scopeId(scope.owner())).append("generation", scope.generation())
                .append("value", cipher.encrypt(originContext(scope), "pdk-note-origin", body));
    }

    private void compatibleOrigins(ClientSession session, RequiredNoteScope shared, Document sharedMetadata,
            RequiredNoteScope source, Document sourceMetadata) {
        RequiredNoteOrigin target = retainedOrigin(session, shared, sharedMetadata);
        RequiredNoteOrigin earlier = retainedOrigin(session, source, sourceMetadata);
        if (target == null || earlier == null) throw unavailable();
        if (!target.equals(earlier)) throw originMismatch();
    }

    private static String originContext(RequiredNoteScope scope) {
        return originContext(scope.owner().bindingVersion(), scope.owner().namespace(), scope.generation());
    }

    private static String originContext(long bindingVersion, String namespace, long generation) {
        return JsonWriter.write(List.of(bindingVersion, namespace, generation));
    }

    private static void requireOriginScope(RequiredNoteScope scope) {
        Objects.requireNonNull(scope, "scope");
        if (scope.owner().kind() == RequiredNoteOwner.Kind.GLOBAL) throw new IllegalArgumentException("global notes have no single connector origin");
    }

    private static TapstateException originMismatch() {
        return new TapstateException(IoError.NOTE_ORIGIN_MISMATCH, Map.of(), null);
    }

    private static TapstateException referenced() {
        return new TapstateException(IoError.NOTE_REFERENCED, Map.of(), null);
    }

    private <T> T transactionWithInspection(Function<ClientSession, T> body) {
        return MongoStructureFailureScope.inspectOnFailure(client, () -> StoreIo.call(() -> {
            requireActive.run();
            return transaction(body);
        }));
    }

    private <T> T transaction(Function<ClientSession, T> body) {
        return transaction(body, false);
    }

    private <T> T transaction(Function<ClientSession, T> body, boolean recoverReadCheckout) {
        var retryCheckout = new java.util.concurrent.atomic.AtomicBoolean(recoverReadCheckout);
        try (ClientSession session = client.startSession()) {
            return session.withTransaction(() -> {
                try {
                    MongoStructureFailureScope.beginCallback();
                    requireActive.run();
                    if (retirement != null) {
                        checkRetiringOwner(session, retirement, false);
                        checkRetirementToken(session, retirement);
                    }
                    T result = body.apply(session);
                    requireActive.run();
                    return result;
                } catch (com.mongodb.MongoConnectionPoolClearedException checkout) {
                    // Only this read-only callback may retry an unsent checkout under the
                    // original transaction deadline. Commit uncertainty stays with the driver.
                    if (!checkout.hasErrorLabel(MongoException.UNKNOWN_TRANSACTION_COMMIT_RESULT_LABEL)
                            && retryCheckout.compareAndSet(true, false))
                        checkout.addLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL);
                    throw checkout;
                }
            }, TRANSACTION);
        }
    }

    private Document verifyScope(ClientSession session, RequiredNoteScope scope, boolean write) {
        Objects.requireNonNull(scope, "scope");
        checkOwner(session, scope.owner(), write);
        return verifyPhysicalScope(session, scope, write);
    }

    private Document verifyPhysicalScope(ClientSession session, RequiredNoteScope scope, boolean write) {
        Document document = scopes.find(session, byScope(scope.owner())).first();
        RequiredNoteScope observed = scopeOf(scope.owner(), document);
        if (observed.generation() != scope.generation()) throw unavailable();
        // A first origin writer and cancellation both change this scope. On a retry use the
        // cancellation record from the same snapshot before authorizing the empty namespace.
        if (scope.owner().kind() == RequiredNoteOwner.Kind.CHAIN && document.getLong("originGeneration") == 0
                && document.getLong("writeFence") > 0)
            MongoCaptureCancellation.next(session, database, scope.owner());
        if (write) fencePhysicalScope(session, scope, document);
        return document;
    }

    private void fencePhysicalScope(ClientSession session, RequiredNoteScope scope, Document document) {
        if (document.getLong("writeFence") >= Long.MAX_VALUE - 1) throw unreadable("writeFence");
        if (scopes.updateOne(session, byScope(scope.owner()).append("generation", scope.generation()),
                new Document("$inc", new Document("writeFence", 1L))).getMatchedCount() != 1) throw unavailable();
    }

    private void checkBinding(ClientSession session, RequiredNoteOwner owner) {
        Document cluster = identity.find(session, new Document("_id", "cluster")).first();
        checkBinding(cluster, owner);
    }

    private void checkBinding(Document cluster, RequiredNoteOwner owner) {
        if (cluster == null || !MongoConfigurationDomain.LAYOUT.equals(cluster.get("layoutId"))
                || !Long.valueOf(owner.bindingVersion()).equals(cluster.get("bindingVersion"))) throw unavailable();
        if (owner.kind() == RequiredNoteOwner.Kind.GLOBAL && !owner.ownerId().equals(cluster.get("clusterId"))) {
            throw unavailable();
        }
    }

    private void checkOwner(ClientSession session, RequiredNoteOwner owner, boolean write) {
        checkOwner(session,owner,write,false);
    }
    private void checkOwner(ClientSession session, RequiredNoteOwner owner, boolean write,boolean authoringOnly) {
        checkBinding(session, owner);
        if (retirement != null) {
            if (owner.kind() != RequiredNoteOwner.Kind.GLOBAL && !retirement.scope().owner().equals(owner)) throw unavailable();
            checkRetiringOwner(session, retirement, write);
            checkRetirementToken(session, retirement);
            return;
        }
        if (owner.kind() == RequiredNoteOwner.Kind.PIPELINE) {
            Document operator = operators.find(session, new Document("_id", owner.ownerId())).first();
            checkPipelineOwner(operator, owner, authoringOnly);
            if (write) fenceNoteOwner(session, owner, operator);
        }
    }

    private void fenceNoteOwner(ClientSession session, RequiredNoteOwner owner, Document operator) {
        var filter = new Document("_id", owner.ownerId()).append("stateGeneration", owner.stateGeneration())
                .append("phase", "ACTIVE").append("noteWriteFence", operator.getLong("noteWriteFence"));
        if (operators.updateOne(session, filter,
                new Document("$inc", new Document("noteWriteFence", 1L))).getMatchedCount() != 1) throw unavailable();
    }

    private static void checkPipelineOwner(Document operator, RequiredNoteOwner owner, boolean authoringOnly) {
        PipelineStateMapping mapping;
        try {
            mapping = MongoPipelineStateMappings.decode(owner.ownerId(), operator);
        } catch (TapstateException invalidMapping) {
            throw unavailable();
        }
        if (mapping.phase() != PipelineStateMapping.Phase.ACTIVE || mapping.stateGeneration() != owner.stateGeneration()) {
            throw unavailable();
        }
        var recovery=MongoCacheRecoveryFacts.read(operator);
        if (!authoringOnly && recovery.isPresent() && MongoPipelinePreparationFacts.decode(owner.ownerId(),operator,
                recovery.orElseThrow().targetScope().clusterId()).phase()!=io.tapstate.spi.store.PipelinePreparation.Phase.COMPLETE)
            throw unavailable();
    }

    private SourceConfigCipher cipherForWrite(ClientSession session) {
        SourceConfigCipher cipher = ciphers.currentForWrite();
        if (ciphers.requiresWriteFence()
                && !ciphers.fenceWrite(new SourceConfigWriteScope(session), cipher.activeKeyId())) {
            throw new TapstateException(StoreError.SOURCE_CONFIG_KEYRING_INVALID, Map.of(), null);
        }
        return cipher;
    }

    private void verifyKeyForRetirement(ClientSession session) {
        SourceConfigCipher cipher = ciphers.currentForWrite();
        if (ciphers.requiresWriteFence()
                && !ciphers.verifyKeyInTransaction(new SourceConfigWriteScope(session), cipher.activeKeyId())) {
            throw new TapstateException(StoreError.SOURCE_CONFIG_KEYRING_INVALID, Map.of(), null);
        }
    }

    private static RequiredNoteScope scopeOf(RequiredNoteOwner owner, Document document) {
        if (document == null || !owner.kind().name().equals(document.get("ownerKind"))
                || !owner.ownerId().equals(document.get("ownerId"))
                || !(document.get("generation") instanceof Long generation) || generation < 1) throw unavailable();
        if (!(document.get("writeFence") instanceof Long fence) || fence < 0 || fence == Long.MAX_VALUE) {
            throw unreadable("writeFence");
        }
        if (!(document.get("originGeneration") instanceof Long originGeneration)
                || (originGeneration != 0 && originGeneration.longValue() != generation.longValue())
                || (owner.kind() == RequiredNoteOwner.Kind.GLOBAL && originGeneration != 0)) throw unreadable("originGeneration");
        if (document.containsKey("lastRetirement")) {
            if (!(document.get("lastRetirement") instanceof Document result)
                    || !result.keySet().equals(java.util.Set.of("operationId", "stateGeneration", "fromGeneration", "toGeneration"))
                    || !(result.get("operationId") instanceof String operation) || operation.isBlank()
                    || !(result.get("stateGeneration") instanceof Long state) || state < 1 || state == Long.MAX_VALUE
                    || !(result.get("fromGeneration") instanceof Long from) || from < 1 || from >= Long.MAX_VALUE - 1
                    || !(result.get("toGeneration") instanceof Long to) || to != from + 1 || to > generation
                    || owner.kind() != RequiredNoteOwner.Kind.PIPELINE) throw unreadable("lastRetirement");
        }
        long outgoing = carryCount(document, "outgoingCarries");
        long incoming = carryCount(document, "incomingCarries");
        if ((owner.kind() != RequiredNoteOwner.Kind.CHAIN && outgoing != 0)
                || (owner.kind() != RequiredNoteOwner.Kind.PIPELINE && incoming != 0)) throw unreadable("carryCount");
        return new RequiredNoteScope(owner, generation);
    }

    private RequiredNoteValue decode(RequiredNoteScope scope, String key, Document document) {
        if (document == null) return new RequiredNoteValue(0, null);
        if (!(document.get("revision") instanceof Long revision) || revision < 1
                || !(document.get("deleted") instanceof Boolean deleted)) throw unreadable("revision");
        if (deleted) {
            if (document.containsKey("value")) throw unreadable("value");
            return new RequiredNoteValue(revision, null);
        }
        if (!(document.get("value") instanceof String value)) throw unreadable("value");
        try {
            String plaintext = ciphers.current().decrypt(context(scope, key, revision), "pdk-notes", value);
            return new RequiredNoteValue(revision, Base64.getUrlDecoder().decode(plaintext));
        } catch (TapstateException failure) {
            if (failure.code() != IoError.DOCUMENT_UNREADABLE) throw failure;
            throw unreadable("value");
        } catch (IllegalArgumentException invalidPayload) {
            throw unreadable("value");
        }
    }

    private boolean blocked(ClientSession session, RequiredNoteOwner owner, String key) {
        Document document = migrations.find(session, new Document("_id", markerId(owner, key))).first();
        if (document == null) return false;
        if (!Boolean.TRUE.equals(document.get("blocked"))) throw unreadable("migration");
        return true;
    }

    private void block(ClientSession session, RequiredNoteOwner owner, String key) {
        if (blocked(session, owner, key)) return;
        migrations.updateOne(session, new Document("_id", markerId(owner, key)),
                new Document("$setOnInsert", new Document("blocked", true)), new UpdateOptions().upsert(true));
    }

    private static String context(RequiredNoteScope scope, String key, long revision) {
        return JsonWriter.write(List.of(scope.owner().bindingVersion(), scope.owner().namespace(),
                scope.generation(), key, revision));
    }

    private static Document scopeId(RequiredNoteOwner owner) {
        return new Document("bindingVersion", owner.bindingVersion()).append("namespace", owner.namespace());
    }

    private static Document byScope(RequiredNoteOwner owner) {
        return new Document("_id", scopeId(owner));
    }

    private static Document notePrefix(RequiredNoteOwner owner, long generation) {
        return scopeId(owner).append("generation", generation);
    }

    private static Document noteId(RequiredNoteScope scope, String key) {
        return notePrefix(scope.owner(), scope.generation()).append("key", key);
    }

    private static Document byNote(RequiredNoteScope scope, String key) {
        return new Document("_id", noteId(scope, key));
    }

    private static Document markerId(RequiredNoteOwner owner, String key) {
        return scopeId(owner).append("key", key);
    }

    private static TapstateException unavailable() {
        return new TapstateException(IoError.NOTE_SCOPE_UNAVAILABLE, Map.of(), null);
    }

    private static TapstateException unreadable(String field) {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "required-note", "field", field), null);
    }

    private static final class Refused extends RuntimeException {
        private Refused() { super(null, null, false, false); }
    }
}
