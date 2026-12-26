package io.tapstate.adapters.mongostore;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.MongoCollection;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.OnFullLoad;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.spi.store.*;
import java.util.*;
import org.bson.Document;
import org.bson.RawBsonDocument;
import org.bson.codecs.DocumentCodec;
import org.bson.types.Binary;
import io.tapstate.core.common.PreparedTargetModel;

/** The original CACHE client owns both target preparation facts and their Pipeline claim competition. */
final class MongoSinkPreparationStore implements SinkPreparationStore, io.tapstate.spi.store.internal.PreparedTargetReader {
    private static final String MATCH_LAYOUT = "matchLayout";
    private static final String TARGETS = "targets";
    private static final String REPLACE = "requiresFullReplacement";
    private static final String FORMAT_VERSION = "formatVersion";
    private static final String PREPARATION_ID = "preparationId";
    private static final String SINK_PREPARATIONS = "sinkPreparations";
    private static final String TARGET = "target";
    private static final String INPUT = "input";
    private static final String CANONICAL = "canonical";
    private final MongoCachePipelineAccess access;

    MongoSinkPreparationStore(MongoCachePipelineAccess access) {
        this.access = Objects.requireNonNull(access, "access");
    }

    static Document initial(String preparationId) {
        if (!UUID.fromString(preparationId).toString().equals(preparationId))
            throw new IllegalArgumentException("preparation id must be canonical");
        return new Document(FORMAT_VERSION, 1)
                .append(PREPARATION_ID, preparationId)
                .append(TARGETS, null);
    }

    static void requireInitial(Document claim, String preparationId, PipelineIntentScope scope) {
        if (!initial(preparationId).equals(claim.get(SINK_PREPARATIONS))) throw rebuild(scope);
    }

    // Reset discards the previous receipts. Keep the obligation to replace the target even
    // if the next definition drops every explicit key, or reset is requested again before start.
    Document resetInitial(ClientSession session, Document claim, String preparationId) {
        var next = initial(preparationId);
        var previous = marker(claim);
        if (needsReplacement(session, previous)) next.append(REPLACE, true);
        return next;
    }

    private boolean needsReplacement(ClientSession session, Document previous) {
        boolean pending = previous.containsKey(REPLACE);
        if (previous.get(TARGETS) == null) return pending;
        var manifest = documents(previous.get(TARGETS));
        if (manifest.stream().anyMatch(entry -> entry.containsKey("matchFields"))) return true;
        if (!pending) return false;

        // An interrupted clear can have a frozen roster but only a subset of READY receipts.
        var rows = verifyClosure(session, manifest, previous.getString(PREPARATION_ID));
        boolean replaced = false;
        for (var raw : rows.values()) {
            var receipt = decode(raw);
            if (receipt.input().key().purpose() != PipelineNode.Purpose.SYNC) continue;
            if (receipt.phase() != Phase.READY || !clearsTarget(receipt.input())) return true;
            replaced = true;
        }
        return !replaced;
    }

    static void requireResetInitial(Document claim, String preparationId, PipelineIntentScope scope) {
        var expected = initial(preparationId);
        Object actual = claim.get(SINK_PREPARATIONS);
        if (expected.equals(actual)) return;
        if (!expected.append(REPLACE, true).equals(actual)) throw rebuild(scope);
    }

    @Override
    public boolean requiresFullReplacement() {
        return access.metadataTransaction(SystemCollections.CACHE_SINK_PREPARATIONS, false, session -> {
            var control = marker(claim(session));
            return control.get(TARGETS) == null && control.containsKey(REPLACE);
        });
    }

    private static boolean clearsTarget(Input input) {
        return input.fullLoad() && input.policy() == OnFullLoad.CLEAR;
    }

    private void requireReplacement(Document marker, List<Input> inputs) {
        // A reset of an inferred-key task has no marker. Its first explicit selection
        // still needs a clearing snapshot across the whole roster.
        boolean selectedAfterReset = access.scope.stateGeneration() > 1
                && inputs.stream().anyMatch(input -> !input.matchFields().isEmpty());
        if (!selectedAfterReset && !marker.containsKey(REPLACE)) return;
        for (var input : inputs) {
            var key = input.key();
            if (key.purpose() == PipelineNode.Purpose.SYNC && !clearsTarget(input)) throw unverified(key);
        }
    }

    @Override
    public void prepareTargets(List<Input> originalTargets) {
        var captured = List.copyOf(originalTargets);
        var manifest = sortedTargets(captured).values().stream().map(MongoSinkPreparationStore::input).toList();
        requireWriter();
        access.metadataTransaction(
                SystemCollections.CACHE_SINK_PREPARATIONS,
                true,
                session -> {
                    var claim = claim(session);
                    var before = marker(claim);
                    String operation = before.getString(PREPARATION_ID);
                    if (before.get(TARGETS) != null) {
                        verifyOriginalTargets(session, before, manifest, operation);
                        return null;
                    }
                    requireReplacement(before, captured);
                    if (SystemCollections.CACHE_SINK_PREPARATIONS
                                    .on(access.database)
                                    .find(session, scopeFilter(access.scope))
                                    .first()
                            != null) throw rebuild(access.scope);
                    for (var input : captured)
                        SystemCollections.CACHE_SINK_PREPARATIONS
                                .on(access.database)
                                .insertOne(
                                        session,
                                        row(
                                                new Snapshot(
                                                        input,
                                                        operation,
                                                        0,
                                                        Phase.PREPARING,
                                                        null,
                                                        null)));
                    var next = new Document(before).append(TARGETS, manifest);
                    if (SystemCollections.CACHE_WORKLOAD_CLAIMS
                                    .on(access.database)
                                    .updateOne(
                                            session,
                                            new Document(
                                                            "_id",
                                                            MongoWorkloadClaimStore.id(
                                                                    access.originalClaim().key()))
                                                    .append(SINK_PREPARATIONS, before),
                                            new Document(
                                                    "$set", new Document(SINK_PREPARATIONS, next)))
                                    .getMatchedCount()
                            != 1) throw fenced();
                    return null;
                });
    }

    @Override
    public List<Prepared> resolveModels(
            List<Prepared> candidates, PipelinePreparationInputs authoring) {
        var captured = List.copyOf(candidates);
        captured.forEach(this::validateModel);
        requireWriter();
        return access.metadataTransaction(
                SystemCollections.CACHE_SINK_PREPARATIONS,
                false,
                session -> {
                    var originalClaim = claim(session);
                    var control = marker(originalClaim);
                    if (control.get(TARGETS) == null) return captured;
                    var manifest = documents(control.get(TARGETS));
                    var rows = verifyClosure(session, manifest, control.getString(PREPARATION_ID));
                    var answer = new ArrayList<Prepared>();
                    boolean authoringVerified = false;
                    for (var candidate : captured) {
                        var key = candidate.input().key();
                        var resolved = resolveModel(originalRow(session, key, rows.get(key)), candidate);
                        if (!authoringVerified && !resolved.input().modelHash().equals(candidate.input().modelHash())) {
                            var claims = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(access.database);
                            new MongoWorkloadClaimStore(claims).inStrictSession(session).decodeStored(originalClaim);
                            var retained = MongoPipelineSourcePreparations.retained(originalClaim, access.scope);
                            if (!retained.equals(authoring)) throw rebuild(access.scope);
                            authoringVerified = true;
                        }
                        answer.add(resolved);
                    }
                    return List.copyOf(answer);
                });
    }

    private Document originalRow(ClientSession session, Key key, Document row) {
        var expectedId = id(key);
        if (row != null && sameBsonId(expectedId, row.get("_id", Document.class))) return row;
        return SystemCollections.CACHE_SINK_PREPARATIONS.on(access.database)
                .find(session, new Document("_id", expectedId)).first();
    }

    private Prepared resolveModel(Document raw, Prepared candidate) {
        // verifyClosure checked every original input and preparation ID in this transaction.
        var original = decode(raw).input();
        if (!original.key().equals(candidate.input().key())
                || original.policy() != candidate.input().policy()
                || original.fullLoad() != candidate.input().fullLoad()) throw rebuild(access.scope);
        requireOriginalMatchFields(original, candidate.input());
        var body = storedModel(raw);
        if (body.isEmpty()) {
            if (!original.equals(candidate.input())) throw rebuild(access.scope);
            return candidate;
        }
        return new Prepared(original, body.orElseThrow());
    }

    @Override
    public boolean hasPreparedModels() {
        return access.metadataTransaction(SystemCollections.CACHE_SINK_PREPARATIONS, false,
                session -> inspectSinks(session, claim(session), false).hasPreparedModels());
    }

    // A stopped proof cannot finish an interrupted preparation or admit newly selected tables.
    StoppedBatch stoppedTargets(PipelinePreparationInputs expected, List<Input> candidate, List<MatchLayout> layout) {
        requireWriter();
        var proposed = candidate == null ? null : sortedTargets(List.copyOf(candidate));
        return access.metadataTransaction(SystemCollections.CACHE_SINK_PREPARATIONS, false, session -> {
            var claim = requireClaimScope(access.verifyOriginalClaim(session, true));
            var held = readyTargets(session, claim, expected);
            if (proposed != null) requireReplacementFits(claim, held.control(), held.rows(), proposed, layout);
            return held.batch();
        });
    }

    private record ReadyTargets(Document control, Map<Key, Document> rows, StoppedBatch batch) {}

    private ReadyTargets readyTargets(ClientSession session, Document claim, PipelinePreparationInputs expected) {
        var authoring = MongoPipelineSourcePreparations.retained(claim, access.scope);
        if (expected != null && !authoring.equals(expected)) throw rebuild(access.scope);
        var targets = new ArrayList<Input>();
        var control = marker(claim, targets);
        if (targets.isEmpty()) throw rebuild(access.scope);
        var rows = verifyClosure(session, documents(control.get(TARGETS)), control.getString(PREPARATION_ID));
        var result = new ArrayList<Snapshot>();
        var modeled = new HashSet<Key>();
        for (var target : targets) {
            var raw = rows.get(target.key());
            // Document.equals ignores the order of embedded _id fields. Point lookups do not.
            if (!sameBsonId(id(target.key()), raw.get("_id", Document.class))) throw unreadable();
            var held = decode(raw);
            if (held.phase() != Phase.READY) throw rebuild(access.scope);
            if (raw.containsKey("targetModel")) modeled.add(target.key());
            result.add(held);
        }
        return new ReadyTargets(control, rows, new StoppedBatch(authoring, result, modeled, readLayout(control)));
    }

    /** Called inside the successor capture transaction. A retry must observe the entire successor batch. */
    void switchMatchFields(ClientSession session, MatchFieldChange change, boolean retry) {
        var claim = access.verifyOriginalClaim(session, true);
        var held = readyTargets(session, claim, retry ? change.candidate() : change.original());
        var proposed = sortedTargets(change.targets());
        requireReplacementFits(claim, held.control(), held.rows(), proposed, change.layout());
        var before = change.baseline();
        var expected = new ArrayList<Snapshot>();
        var manifest = new ArrayList<Document>();
        var originals = before.receipts().iterator();
        for (var next : proposed.values()) {
            var old = originals.next();
            if (!old.input().key().equals(next.key())) throw unverified(next.key());
            expected.add(new Snapshot(next, old.operationId(), old.revision(), old.phase(), old.originalClaim(), old.result()));
            manifest.add(input(next));
        }
        if (before.receipts().equals(expected)
                || !held.batch().equals(retry ? new StoppedBatch(change.candidate(), expected, before.modeled(), change.layout()) : before)) {
            throw rebuild(access.scope);
        }
        if (retry) return;
        if (change.nest() != null) MongoStoppedNest.replace(session, access, change.nest());

        var table = SystemCollections.CACHE_SINK_PREPARATIONS.on(access.database);
        for (var encoded : manifest) {
            var key = encoded.get("key", Document.class);
            if (table.updateOne(session, new Document("_id", key),
                    new Document("$set", new Document(INPUT, encoded))).getMatchedCount() != 1) throw fenced();
        }
        var replacement = withLayout(held.control(), manifest, change.layout());
        var update = new Document(SINK_PREPARATIONS, replacement)
                .append("pipelineSources", MongoPipelineSourcePreparations.encode(change.candidate()));
        if (SystemCollections.CACHE_WORKLOAD_CLAIMS.on(access.database)
                .updateOne(session, new Document("_id", claim.get("_id")), new Document("$set", update))
                .getMatchedCount() != 1) throw fenced();
    }

    /** Size the exact READY receipts and their common manifest without modifying either. */
    private void requireReplacementFits(Document claim, Document control, Map<Key, Document> rows,
            Map<String, Input> proposed, List<MatchLayout> layout) {
        if (proposed.size() != rows.size()) throw rebuild(access.scope);
        if (!layout.isEmpty()) requireLayout(layout, proposed.values());
        var manifest = new ArrayList<Document>();
        for (var next : proposed.values()) {
            var raw = rows.get(next.key());
            if (raw == null || next.key().purpose() != PipelineNode.Purpose.SYNC) throw unverified(next.key());
            var original = decodeInput(raw.get(INPUT, Document.class));
            if (!original.modelHash().equals(next.modelHash()) || original.policy() != next.policy()
                    || original.fullLoad() != next.fullLoad()) throw unverified(next.key());
            var encoded = input(next);
            requireRowBudget(new Document(raw).append(INPUT, encoded), next.key().target());
            manifest.add(encoded);
        }
        requireClaimBudget(claim, withLayout(control, manifest, layout));
    }

    private static final int MAX_BSON_BYTES = 16 * 1024 * 1024;

    private void requireClaimBudget(Document claim, Document replacement) {
        int bytes = MongoConnectionDiagnostic.bsonSize(new Document(claim).append(SINK_PREPARATIONS, replacement));
        int limit = MAX_BSON_BYTES;
        if (bytes > limit) throw capacity("all-targets", bytes, limit);
    }

    PipelineCachePreparations.RetainedSinks retainedSinks(ClientSession session, Document preparedClaim) {
        return inspectSinks(session, requireClaimScope(preparedClaim), true);
    }

    private PipelineCachePreparations.RetainedSinks inspectSinks(ClientSession session, Document claim, boolean retainedStartup) {
        var targets = new ArrayList<Input>();
        var control = marker(claim, targets);
        if (control.get(TARGETS) == null) return new PipelineCachePreparations.RetainedSinks(false, targets);
        // Opening capture can replace writer evidence before the final roster transaction.
        var rows = verifyClosure(session, documents(control.get(TARGETS)), control.getString(PREPARATION_ID),
                retainedStartup ? access.originalClaim() : null);
        for (var input : targets) {
            var key = input.key();
            var raw = originalRow(session, key, retainedStartup ? rows.get(key) : null);
            if (storedModel(raw).isPresent()) return new PipelineCachePreparations.RetainedSinks(true, targets, readLayout(control));
        }
        return new PipelineCachePreparations.RetainedSinks(false, targets, readLayout(control));
    }

    private static boolean sameBsonId(Document expected, Document actual) {
        // Embedded IDs used by Mongo point lookups are sensitive to field order.
        var codec = new DocumentCodec();
        return new RawBsonDocument(expected, codec).getByteBuffer().asNIO()
                .equals(new RawBsonDocument(actual, codec).getByteBuffer().asNIO());
    }

    @Override
    public Optional<Prepared> retainedModel(
            Key key, OnFullLoad policy, boolean fullLoad, PipelinePreparationInputs authoring) {
        return Optional.ofNullable(
                retainedModels(List.of(key), policy, fullLoad, authoring).get(key));
    }

    @Override
    public Map<Key, Prepared> retainedModels(
            Collection<Key> keys,
            OnFullLoad policy,
            boolean fullLoad,
            PipelinePreparationInputs authoring) {
        var captured = List.copyOf(keys);
        for (var key : captured) {
            if (!access.scope.equals(key.scope())) throw fenced();
        }
        requireWriter();
        return access.metadataTransaction(
                SystemCollections.CACHE_SINK_PREPARATIONS,
                false,
                session -> {
                    var control = marker(claim(session));
                    if (control.get(TARGETS) == null) return Map.of();
                    var manifest = documents(control.get(TARGETS));
                    var rows = verifyClosure(session, manifest, control.getString(PREPARATION_ID));
                    boolean hasBody =
                            captured.stream()
                                    .map(rows::get)
                                    .filter(Objects::nonNull)
                                    .anyMatch(row -> storedModel(row).isPresent());
                    boolean sameAuthoring =
                            hasBody
                                    && authoring != null
                                    && MongoPipelineSourcePreparations.retained(
                                                    session, access.database, access.scope)
                                            .equals(authoring);
                    return retainedModels(captured, rows, policy, fullLoad, sameAuthoring);
                });
    }

    private Map<Key, Prepared> retainedModels(
            List<Key> captured,
            Map<Key, Document> rows,
            OnFullLoad policy,
            boolean fullLoad,
            boolean sameAuthoring) {
        var result = new LinkedHashMap<Key, Prepared>();
        for (var key : captured) {
            var raw = rows.get(key);
            if (raw == null) continue;
            var original = decode(raw).input();
            if (original.policy() != policy || original.fullLoad() != fullLoad)
                throw rebuild(access.scope);
            var body = storedModel(raw);
            if (body.isPresent() && sameAuthoring)
                result.put(key, new Prepared(original, body.orElseThrow()));
        }
        return Map.copyOf(result);
    }

    @Override
    public void prepareModels(List<Prepared> targets) {
        prepareTargets(targets.stream().map(Prepared::input).toList(), targets);
    }

    @Override
    public void prepareTargets(List<Input> originalTargets, List<Prepared> originalModels) {
        prepareTargets(originalTargets, originalModels, List.of());
    }

    @Override
    public void prepareTargets(List<Input> originalTargets, List<Prepared> originalModels, List<MatchLayout> layout) {
        publish(originalTargets, originalModels, layout, null);
    }

    record JoinReplacement(String step, Map<String, String> contracts, Set<String> append,
            java.security.PublicKey trust) {}

    private void verifyReplacement(ClientSession session, String preparation, List<Input> inputs, JoinReplacement proof) {
        var scope = access.scope;
        if (scope.stateGeneration() <= 1 || proof.contracts().isEmpty()) throw fenced();
        var prior = new PipelineIntentScope(scope.clusterId(), scope.bindingVersion(), scope.cacheIncarnation(),
                scope.pipelineId(), scope.stateGeneration() - 1);
        var inventory = SystemCollections.CACHE_OPERATOR_CLEANUP.on(access.database)
                .find(session, new Document("_id", MongoPipelinePreparationFacts.scope(prior))).first();
        if (inventory == null) throw rebuild(scope);
        MongoOperatorInventory.frozen(session, access.database, prior, inventory);
        var retirement = inventory.get("retirement", Document.class);
        if (!preparation.equals(retirement.get("targetPreparationId"))
                || !MongoPipelinePreparationFacts.scope(scope).equals(retirement.get("targetScope"))) throw fenced();
        var left = new HashMap<>(proof.contracts());
        var history = new HashSet<>(proof.append());
        for (var input : inputs) {
            var key = input.key();
            if (key.purpose() != PipelineNode.Purpose.SYNC || !input.fullLoad()) throw unverified(key);
            if (history.remove(key.nodeId()) && input.matchFields().isEmpty()) continue;
            var contract = left.remove(key.nodeId());
            if (contract == null || MongoJoinResultStore.submission(access, proof.step(), contract, proof.trust(), session)
                    .challenge().previous() != null) throw unverified(key);
        }
        if (!left.isEmpty() || !history.isEmpty()) throw fenced();
    }

    void publish(List<Input> originalTargets, List<Prepared> originalModels, List<MatchLayout> layout,
            JoinReplacement proof) {
        var authored = List.copyOf(layout);
        var captured = List.copyOf(originalTargets);
        var sorted = sortedTargets(captured);
        if (!authored.isEmpty()) requireLayout(authored, sorted.values());
        var bodies = modelBodies(originalModels, sorted);
        requireWriter();
        var manifest = sorted.values().stream().map(MongoSinkPreparationStore::input).toList();
        access.metadataTransaction(
                SystemCollections.CACHE_SINK_PREPARATIONS,
                true,
                session -> {
                    var table = SystemCollections.CACHE_SINK_PREPARATIONS.on(access.database);
                    var claim = claim(session);
                    var before = marker(claim);
                    String operation = before.getString(PREPARATION_ID);
                    if (before.get(TARGETS) != null) {
                        var rows = verifyOriginalTargets(session, before, manifest, operation);
                        backfillModels(session, table, operation, sorted, bodies, rows);
                        return null;
                    }
                    if (proof == null) requireReplacement(before, captured);
                    else verifyReplacement(session, operation, captured, proof);
                    if (table.find(session, scopeFilter(access.scope)).first() != null)
                        throw rebuild(access.scope);
                    var replacements = new LinkedHashMap<Document, Document>();
                    for (var entry : sorted.entrySet()) {
                        var input = entry.getValue();
                        var held = new Snapshot(input, operation, 0, Phase.PREPARING, null, null);
                        var bytes = bodies.get(entry.getKey());
                        if (bytes != null) requirePublicationBudget(held, bytes);
                        replacements.put(id(input.key()), row(held, bytes));
                    }
                    for (var encoded : replacements.values()) {
                        table.insertOne(session, encoded);
                    }
                    var next = withLayout(before, manifest, authored);
                    if (!authored.isEmpty()) requireClaimBudget(claim, next);
                    publishManifest(session, before, next);
                    return null;
                });
    }

    private Map<String, Input> sortedTargets(List<Input> targets) {
        var sorted = new TreeMap<String, Input>();
        for (var input : targets) {
            requireScope(input);
            if (!input.matchFields().isEmpty() && input.matchOriginHash() == null) throw unverified(input.key());
            if (sorted.put(id(input.key()).toJson(), input) != null)
                throw new IllegalArgumentException(
                        "target preparation cannot repeat a physical target");
        }
        return sorted;
    }

    private Map<String, byte[]> modelBodies(
            List<Prepared> originalModels, Map<String, Input> sorted) {
        var bodies = new HashMap<String, byte[]>();
        long total = 0;
        for (var model : List.copyOf(originalModels)) {
            validateModel(model);
            String key = id(model.input().key()).toJson();
            byte[] canonical = model.canonical();
            if (!model.input().equals(sorted.get(key))
                    || bodies.put(key, canonical) != null)
                throw new IllegalArgumentException(
                        "prepared body does not match the complete roster");
            total += canonical.length;
            requireScopeBudget(total);
        }
        return bodies;
    }

    private void backfillModels(
            ClientSession session,
            MongoCollection<Document> table,
            String operation,
            Map<String, Input> sorted,
            Map<String, byte[]> bodies,
            Map<Key, Document> rows) {
        var originals = new LinkedHashMap<Document, Document>();
        var replacements = new LinkedHashMap<Document, Document>();
        long retainedTotal = 0;
        for (var entry : sorted.entrySet()) {
            var input = entry.getValue();
            var raw = originalRow(session, input.key(), rows.get(input.key()));
            var held = decode(raw);
            if (!held.input().equals(input) || !held.operationId().equals(operation))
                throw rebuild(access.scope);
            var bytes = retainedBody(raw, bodies.get(entry.getKey())).orElse(null);
            if (bytes != null) retainedTotal += bytes.length;
            var upgraded = row(held, bytes);
            if (bytes != null) requirePublicationBudget(held, bytes);
            originals.put(id(input.key()), raw);
            replacements.put(id(input.key()), upgraded);
        }
        requireScopeBudget(retainedTotal);
        for (var entry : replacements.entrySet()) {
            var before = originals.get(entry.getKey());
            if (!entry.getValue().equals(before)
                    && table.replaceOne(session, before, entry.getValue()).getMatchedCount() != 1)
                throw fenced();
        }
    }

    private Optional<byte[]> retainedBody(Document raw, byte[] proposed) {
        var existing = storedModel(raw);
        if (existing.isPresent()
                && proposed != null
                && !Arrays.equals(existing.orElseThrow(), proposed)) throw rebuild(access.scope);
        return existing.isPresent() ? existing : Optional.ofNullable(proposed);
    }

    private void publishManifest(ClientSession session, Document before, Document next) {
        if (SystemCollections.CACHE_WORKLOAD_CLAIMS
                        .on(access.database)
                        .updateOne(
                                session,
                                new Document(
                                                "_id",
                                                MongoWorkloadClaimStore.id(
                                                        access.originalClaim().key()))
                                        .append(SINK_PREPARATIONS, before),
                                new Document("$set", new Document(SINK_PREPARATIONS, next)))
                        .getMatchedCount()
                != 1) throw fenced();
    }

    private void requirePublicationBudget(Snapshot held, byte[] bytes) {
        requireRowBudget(row(held, bytes), held.input().key().target());
        if (held.phase() == Phase.PREPARING) {
            var originalClaim =
                    held.revision() == 0 ? access.originalClaim() : held.originalClaim();
            if (held.revision() == 0)
                requireRowBudget(
                        row(
                                new Snapshot(
                                        held.input(),
                                        held.operationId(),
                                        1,
                                        Phase.PREPARING,
                                        originalClaim,
                                        null),
                                bytes),
                        held.input().key().target());
            requireRowBudget(
                    row(
                            new Snapshot(
                                    held.input(),
                                    held.operationId(),
                                    2,
                                    Phase.READY,
                                    originalClaim,
                                    new Result(true)),
                            bytes),
                    held.input().key().target());
        }
    }

    private void validateModel(Prepared model) {
        requireScope(model.input());
        var bytes = model.canonical();
        requireScopeBudget(bytes.length);
        try {
            var decoded = PreparedTargetModel.decode(bytes);
            if (!decoded.name().equals(model.input().key().target())
                    || !PreparedTargetModel.hash(bytes).equals(model.input().modelHash()))
                throw unreadable();
        } catch (IllegalArgumentException invalid) {
            throw unreadable();
        }
    }

    private void requireRowBudget(Document row, String target) {
        int bytes = new RawBsonDocument(row, new DocumentCodec()).getByteBuffer().remaining();
        if (bytes > MAX_BSON_BYTES) throw capacity(target, bytes, MAX_BSON_BYTES);
    }

    private void requireScopeBudget(long bytes) {
        if (bytes > MAX_SCOPE_MODEL_BYTES)
            throw capacity("all-targets", bytes, MAX_SCOPE_MODEL_BYTES);
    }

    private TapstateException capacity(String target, long bytes, long limit) {
        return new TapstateException(
                IoError.SINK_MODEL_CAPACITY,
                Map.of(
                        "pipeline",
                        access.scope.pipelineId(),
                        TARGET,
                        target,
                        "bytes",
                        bytes,
                        "limit",
                        limit),
                null);
    }

    private static List<Document> documents(Object value) {
        if (!(value instanceof List<?> list)) throw unreadable();
        var result = new ArrayList<Document>();
        for (Object entry : list) {
            if (!(entry instanceof Document document)) throw unreadable();
            result.add(document);
        }
        return result;
    }

    @Override
    public Optional<byte[]> readPreparedTarget(Input original) {
        requireScope(original);
        return access.metadataTransaction(SystemCollections.CACHE_SINK_PREPARATIONS, false, session -> {
            var receipt = receiptRow(session, original, null);
            if (receipt.snapshot().phase() != Phase.READY) throw rebuild(access.scope);
            // readReceipt already verified the canonical bytes, digest, identity and exact row shape.
            var body = receipt.document().get("targetModel", Document.class);
            return body == null ? Optional.empty() : Optional.of(body.get(CANONICAL, Binary.class).getData().clone());
        });
    }

    @Override
    public Snapshot load(Input original) {
        requireScope(original);
        var snapshot = snapshotReceipt(original);
        if (snapshot != null) return snapshot.snapshot();
        return access.metadataTransaction(
                SystemCollections.CACHE_SINK_PREPARATIONS,
                false,
                session -> require(session, original));
    }

    @Override
    public List<Snapshot> loadMany(List<Input> originals) {
        return readReceipts(originals).receipts();
    }

    @Override
    public Batch readReceipts(List<Input> originals) {
        var inputs = List.copyOf(originals);
        inputs.forEach(this::requireScope);
        if (inputs.isEmpty()) return new Batch(List.of(), Set.of());
        if (inputs.size() == 1) {
            var snapshot = snapshotReceipt(inputs.getFirst());
            if (snapshot != null) return new Batch(List.of(snapshot.snapshot()),
                    snapshot.document().containsKey("targetModel") ? Set.of(inputs.getFirst()) : Set.of());
        }
        return access.metadataTransaction(SystemCollections.CACHE_SINK_PREPARATIONS, false, session -> {
            var control = marker(claim(session));
            if (!(control.get(TARGETS) instanceof List<?> targets)) throw rebuild(access.scope);
            var manifest = new HashSet<>(targets);
            var requested = new LinkedHashMap<Key, Input>();
            for (var expected : inputs) {
                if (!manifest.contains(input(expected))) throw rebuild(access.scope);
                var previous = requested.put(expected.key(), expected);
                if (previous != null && !previous.equals(expected)) throw rebuild(access.scope);
            }
            var modeled = new HashSet<Input>();
            var found = new HashMap<Key, Snapshot>();
            var query = new Document("_id", new Document("$in", requested.keySet().stream().map(MongoSinkPreparationStore::id).toList()));
            try (var cursor = SystemCollections.CACHE_SINK_PREPARATIONS.on(access.database).find(session, query).batchSize(32).iterator()) {
                while (cursor.hasNext()) {
                    var raw = cursor.next();
                    var held = decode(raw);
                    if (!held.input().equals(requested.get(held.input().key()))
                            || !held.operationId().equals(control.getString(PREPARATION_ID))) throw rebuild(access.scope);
                    if (raw.containsKey("targetModel")) {
                        requireRowBudget(raw, held.input().key().target());
                        modeled.add(held.input());
                    }
                    if (found.put(held.input().key(), held) != null) throw rebuild(access.scope);
                }
            }
            if (found.size() != requested.size()) throw rebuild(access.scope);
            return new Batch(inputs.stream().map(input -> found.get(input.key())).toList(), modeled);
        });
    }

    @Override
    public Attempt begin(Input original) {
        requireScope(original);
        requireWriter();
        return access.changeSinkReceipt(id(original.key()), (session, captured) -> {
            var receipt = receiptRow(session, original, captured);
            var held = receipt.snapshot();
            if (held.phase() != Phase.PREPARING || held.revision() != 0)
                throw rebuild(access.scope);
            var started =
                    new Snapshot(
                            original,
                            held.operationId(),
                            1,
                            Phase.PREPARING,
                            access.originalClaim(),
                            null);
            replace(session, receipt.document(), started);
            return new Issued(this, started);
        });
    }

    @Override
    public Snapshot complete(Attempt originalAttempt, Result originalResult) {
        Objects.requireNonNull(originalResult, "originalResult");
        if (!(originalAttempt instanceof Issued issued) || issued.owner() != this) throw fenced();
        Snapshot original = issued.original();
        requireWriter();
        if (!access.originalClaim().equals(original.originalClaim())) throw fenced();
        return access.changeSinkReceipt(id(original.input().key()), (session, captured) -> {
            var receipt = receiptRow(session, original.input(), captured);
            var held = receipt.snapshot();
            var ready =
                    new Snapshot(
                            original.input(),
                            original.operationId(),
                            2,
                            Phase.READY,
                            access.originalClaim(),
                            originalResult);
            if (held.equals(ready)) return held;
            if (!held.equals(original)) throw rebuild(access.scope);
            replace(session, receipt.document(), ready);
            return ready;
        });
    }

    private record Issued(MongoSinkPreparationStore owner, Snapshot original) implements Attempt {}

    private void replace(ClientSession session, Document raw, Snapshot next) {
        var table = SystemCollections.CACHE_SINK_PREPARATIONS.on(access.database);
        var bytes = storedModel(raw).orElse(null);
        var replacement = row(next, bytes);
        if (bytes != null) requireRowBudget(replacement, next.input().key().target());
        if (table.replaceOne(session, raw, replacement).getMatchedCount() != 1) throw fenced();
    }

    private ReceiptRow snapshotReceipt(Input expected) {
        var receipt = access.sinkReceipt(id(expected.key()));
        if (receipt == null) return null;
        var control = marker(requireClaimScope(receipt.authority().claim()));
        requireManifestInput(expected, control);
        return new ReceiptRow(receipt.row(), readReceipt(expected, control, receipt.row()));
    }

    private void requireManifestInput(Input expected, Document control) {
        if (!(control.get(TARGETS) instanceof List<?> targets)
                || !targets.contains(input(expected))) throw rebuild(access.scope);
    }

    private Snapshot require(ClientSession session, Input expected) {
        return receiptRow(session, expected, null).snapshot();
    }

    private record ReceiptRow(Document document, Snapshot snapshot) {}

    private ReceiptRow receiptRow(ClientSession session, Input expected, MongoPipelineProofFacts.SinkReceipt captured) {
        var control = marker(captured == null ? claim(session) : requireClaimScope(captured.authority().claim()));
        requireManifestInput(expected, control);
        var raw = captured == null ? SystemCollections.CACHE_SINK_PREPARATIONS.on(access.database)
                .find(session, new Document("_id", id(expected.key()))).first() : captured.row();
        return new ReceiptRow(raw, readReceipt(expected, control, raw));
    }

    private Snapshot readReceipt(Input expected, Document control, Document raw) {
        Snapshot held = decode(raw);
        if (!held.input().equals(expected)
                || !held.operationId().equals(control.getString(PREPARATION_ID)))
            throw rebuild(access.scope);
        if (raw.containsKey("targetModel")) requireRowBudget(raw, held.input().key().target());
        return held;
    }

    private Map<Key, Document> verifyOriginalTargets(ClientSession session, Document marker, List<Document> proposed, String operation) {
        if (proposed.equals(marker.get(TARGETS))) {
            return verifyClosure(session, proposed, operation, access.originalClaim());
        }
        var rows = verifyClosure(session, documents(marker.get(TARGETS)), operation);
        for (var entry : proposed) {
            var candidate = decodeInput(entry);
            var row = rows.get(candidate.key());
            if (row != null) requireOriginalMatchFields(decodeInput(row.get(INPUT, Document.class)), candidate);
        }
        throw rebuild(access.scope);
    }

    private static void requireOriginalMatchFields(Input original, Input proposed) {
        if (original.matchFields().equals(proposed.matchFields())
                && Objects.equals(original.matchOriginHash(), proposed.matchOriginHash())) return;
        throw unverified(original.key());
    }

    private static TapstateException unverified(Key key) {
        return new TapstateException(IoError.SYNC_MATCH_CHANGE_UNVERIFIED,
                Map.of("pipeline", key.scope().pipelineId(), "node", key.nodeId(), "table", key.target()), null);
    }

    private Map<Key, Document> verifyClosure(
            ClientSession session, List<Document> targets, String operation) {
        return verifyClosure(session, targets, operation, null);
    }

    private Map<Key, Document> verifyClosure(
            ClientSession session, List<Document> targets, String operation, WorkloadClaimFence startingClaim) {
        var expected = new HashSet<>(targets);
        long total = 0;
        var result = new LinkedHashMap<Key, Document>();
        try (var rows =
                SystemCollections.CACHE_SINK_PREPARATIONS
                        .on(access.database)
                        .find(session, scopeFilter(access.scope))
                        .iterator()) {
            while (rows.hasNext()) {
                var raw = rows.next();
                var held = decode(raw);
                var bytes = storedModel(raw).orElse(null);
                if (bytes != null) {
                    requireRowBudget(raw, held.input().key().target());
                    total += bytes.length;
                }
                if (!held.operationId().equals(operation) || !expected.remove(input(held.input())))
                    throw rebuild(access.scope);
                // Reject the entire startup before a peer can clear. Only the issuing execution
                // can still confirm an in-flight operation (including deferred preparation).
                if (startingClaim != null && held.phase() == Phase.PREPARING
                        && held.originalClaim() != null && !startingClaim.equals(held.originalClaim()))
                    throw rebuild(access.scope);
                result.put(held.input().key(), raw);
            }
        }
        if (!expected.isEmpty()) throw rebuild(access.scope);
        requireScopeBudget(total);
        return result;
    }

    private Document claim(ClientSession session) {
        var key =
                new WorkloadClaimKey(
                        access.scope.clusterId(),
                        WorkloadClaimType.PIPELINE_ACTUATION,
                        access.scope.pipelineId());
        var claim =
                SystemCollections.CACHE_WORKLOAD_CLAIMS
                        .on(access.database)
                        .find(session, new Document("_id", MongoWorkloadClaimStore.id(key)))
                        .first();
        return requireClaimScope(claim);
    }

    private Document requireClaimScope(Document claim) {
        if (claim == null
                || !MongoPipelinePreparationFacts.scope(access.scope)
                        .equals(claim.get("pipelineScope"))) throw rebuild(access.scope);
        return claim;
    }

    private void requireLayout(List<MatchLayout> layout, Collection<Input> targets) {
        var byNode = new HashMap<String, Map<String, Input>>();
        for (var target : targets) {
            if (target.key().purpose() == PipelineNode.Purpose.SYNC) {
                byNode.computeIfAbsent(target.key().nodeId(), ignored -> new HashMap<>()).put(target.key().target(), target);
            }
        }
        for (var entry : layout) {
            var tables = byNode.remove(entry.node());
            if (tables == null || !tables.keySet().containsAll(entry.overrides())) throw rebuild(access.scope);
            var overrides = Set.copyOf(entry.overrides());
            for (var target : tables.values()) {
                // Override tables require a non-empty selection; non-override tables must match defaults.
                boolean invalid = overrides.contains(target.key().target())
                        ? target.matchFields().isEmpty()
                        : !target.matchFields().equals(entry.defaults());
                if (invalid) throw unverified(target.key());
            }
        }
    }

    private static Document withLayout(Document control, List<Document> manifest, List<MatchLayout> layout) {
        var replacement = new Document(control).append(TARGETS, manifest);
        replacement.remove(MATCH_LAYOUT);
        if (!layout.isEmpty()) replacement.append(MATCH_LAYOUT, layout.stream().map(MongoSinkPreparationStore::encodeLayout).toList());
        return replacement;
    }

    private static Document encodeLayout(MatchLayout layout) {
        return new Document("node", OperatorStateText.encode(layout.node()))
                .append("defaults", layout.defaults().stream().map(OperatorStateText::encode).toList())
                .append("overrides", layout.overrides().stream().map(OperatorStateText::encode).toList());
    }

    private static List<MatchLayout> readLayout(Document control) {
        if (!control.containsKey(MATCH_LAYOUT)) return List.of();
        var result = new ArrayList<MatchLayout>();
        var nodes = new HashSet<String>();
        for (var row : documents(control.get(MATCH_LAYOUT))) {
            var layout = new MatchLayout(OperatorStateText.decode(row.getString("node")),
                    row.getList("defaults", String.class).stream().map(OperatorStateText::decode).toList(),
                    row.getList("overrides", String.class).stream().map(OperatorStateText::decode).toList());
            if (!nodes.add(layout.node()) || !encodeLayout(layout).equals(row)) throw unreadable();
            result.add(layout);
        }
        return List.copyOf(result);
    }

    private boolean validMarkerFields(Document marker) {
        var expected = new HashSet<>(Set.of(FORMAT_VERSION, PREPARATION_ID, TARGETS));
        if (marker.containsKey(REPLACE)) {
            if (access.scope.stateGeneration() <= 1 || !Boolean.TRUE.equals(marker.get(REPLACE))) return false;
            expected.add(REPLACE);
        }
        if (marker.containsKey(MATCH_LAYOUT)) {
            if (marker.get(TARGETS) == null || readLayout(marker).isEmpty()) return false;
            expected.add(MATCH_LAYOUT);
        }
        return marker.keySet().equals(expected);
    }

    private Document marker(Document claim) {
        return marker(claim, null);
    }

    private Document marker(Document claim, List<Input> targets) {
        try {
            if (!(claim.get("pipelinePreparation") instanceof Document prepared)
                    || !(claim.get(SINK_PREPARATIONS) instanceof Document marker)
                    || !validMarkerFields(marker)
                    || !Integer.valueOf(1).equals(marker.get(FORMAT_VERSION))
                    || !prepared.getString(PREPARATION_ID).equals(marker.getString(PREPARATION_ID))
                    || !UUID.fromString(marker.getString(PREPARATION_ID))
                            .toString()
                            .equals(marker.getString(PREPARATION_ID))) throw rebuild(access.scope);
            Object entries = marker.get(TARGETS);
            if (entries != null) {
                if (!(entries instanceof List<?> values)) throw rebuild(access.scope);
                String previous = null;
                for (Object value : values) {
                    if (!(value instanceof Document encoded)) throw rebuild(access.scope);
                    var input = decodeInput(encoded);
                    requireScope(input);
                    if (targets != null) targets.add(input);
                    String key = id(input.key()).toJson();
                    if (previous != null && previous.compareTo(key) >= 0)
                        throw rebuild(access.scope);
                    previous = key;
                }
            }
            return marker;
        } catch (IllegalArgumentException | ClassCastException | NullPointerException bad) {
            throw unreadable();
        }
    }

    private void requireScope(Input original) {
        if (!access.scope.equals(Objects.requireNonNull(original, "originalTarget").key().scope()))
            throw fenced();
    }

    private void requireWriter() {
        if (access.originalClaim() == null || access.originalClaim().executionGeneration() < 1)
            throw fenced();
    }

    static Document scopeFilter(PipelineIntentScope scope) {
        return new Document("_id.scope.clusterId", scope.clusterId())
                .append("_id.scope.bindingVersion", scope.bindingVersion())
                .append("_id.scope.cacheIncarnation", scope.cacheIncarnation())
                .append("_id.scope.pipelineId", scope.pipelineId())
                .append("_id.scope.stateGeneration", scope.stateGeneration());
    }

    static void requireEmpty(
            ClientSession session, MongoDatabase database, PipelineIntentScope scope) {
        if (SystemCollections.CACHE_SINK_PREPARATIONS
                        .on(database)
                        .find(session, scopeFilter(scope))
                        .first()
                != null) throw rebuild(scope);
    }

    static Document id(Key key) {
        return new Document("scope", MongoPipelinePreparationFacts.scope(key.scope()))
                .append("purpose", key.purpose().segment())
                .append("node", OperatorStateText.encode(key.nodeId()))
                .append(TARGET, OperatorStateText.encode(key.target()));
    }

    private static Document input(Input value) {
        var encoded = new Document("key", id(value.key()))
                .append("modelHash", value.modelHash())
                .append("policy", value.policy().yaml())
                .append("fullLoad", value.fullLoad());
        if (!value.matchFields().isEmpty()) {
            encoded.append("matchFields", value.matchFields().stream().map(OperatorStateText::encode).toList());
        }
        if (value.matchOriginHash() != null) encoded.append("matchOriginHash", value.matchOriginHash());
        return encoded;
    }

    private static Input decodeInput(Document value) {
        var key = value.get("key", Document.class);
        var purpose =
                switch (key.getString("purpose")) {
                    case "view" -> PipelineNode.Purpose.VIEW;
                    case "sync" -> PipelineNode.Purpose.SYNC;
                    default -> throw unreadable();
                };
        var policy =
                switch (value.getString("policy")) {
                    case "clear" -> OnFullLoad.CLEAR;
                    case "append" -> OnFullLoad.APPEND;
                    case "fail" -> OnFullLoad.FAIL;
                    default -> throw unreadable();
                };
        if (!(value.get("fullLoad") instanceof Boolean full)) throw unreadable();
        var result =
                new Input(
                        new Key(
                                MongoPipelinePreparationFacts.scope(
                                        key.get("scope", Document.class)),
                                purpose,
                                OperatorStateText.decode(key.getString("node")),
                                OperatorStateText.decode(key.getString(TARGET))),
                        value.getString("modelHash"),
                        policy,
                        full,
                        value.containsKey("matchFields")
                                ? value.getList("matchFields", String.class).stream().map(OperatorStateText::decode).toList()
                                : List.of(),
                        value.getString("matchOriginHash"));
        if (!input(result).equals(value)) throw unreadable();
        return result;
    }

    private static Document row(Snapshot value) {
        return new Document("_id", id(value.input().key()))
                .append(FORMAT_VERSION, 1)
                .append(INPUT, input(value.input()))
                .append("operationId", value.operationId())
                .append("revision", value.revision())
                .append("phase", value.phase().name())
                .append(
                        "originalClaim",
                        value.originalClaim() == null
                                ? null
                                : WorkloadClaimDocuments.stored(value.originalClaim()))
                .append(
                        "result",
                        value.result() == null
                                ? null
                                : new Document("created", value.result().created()));
    }

    private static Document row(Snapshot value, byte[] canonical) {
        var row = row(value);
        if (canonical != null)
            row.put(
                    "targetModel",
                    new Document(FORMAT_VERSION, 1).append(CANONICAL, new Binary(canonical)));
        if (canonical != null) row.put(FORMAT_VERSION, 2);
        return row;
    }

    private static Optional<byte[]> storedModel(Document row) {
        if (row == null) throw unreadable();
        if (Integer.valueOf(1).equals(row.get(FORMAT_VERSION))) return Optional.empty();
        try {
            var body = row.get("targetModel", Document.class);
            if (body == null
                    || !body.keySet().equals(Set.of(FORMAT_VERSION, CANONICAL))
                    || !Integer.valueOf(1).equals(body.get(FORMAT_VERSION))
                    || !(body.get(CANONICAL) instanceof Binary binary)
                    || binary.getType() != 0) throw unreadable();
            var bytes = binary.getData();
            var model = PreparedTargetModel.decode(bytes);
            var input = decodeInput(row.get(INPUT, Document.class));
            if (!model.name().equals(input.key().target())
                    || !PreparedTargetModel.hash(bytes).equals(input.modelHash()))
                throw unreadable();
            return Optional.of(bytes.clone());
        } catch (IllegalArgumentException | ClassCastException | NullPointerException invalid) {
            throw unreadable();
        }
    }

    private static Snapshot decode(Document value) {
        if (value == null) throw unreadable();
        try {
            if ((!Integer.valueOf(1).equals(value.get(FORMAT_VERSION))
                            && !Integer.valueOf(2).equals(value.get(FORMAT_VERSION)))
                    || !(value.get("revision") instanceof Long revision)) throw unreadable();
            Phase phase =
                    switch (value.getString("phase")) {
                        case "PREPARING" -> Phase.PREPARING;
                        case "READY" -> Phase.READY;
                        default -> throw unreadable();
                    };
            var original = value.get("originalClaim", Document.class);
            var result = value.get("result", Document.class);
            if (result != null && !(result.get("created") instanceof Boolean)) throw unreadable();
            var decoded =
                    new Snapshot(
                            decodeInput(value.get(INPUT, Document.class)),
                            value.getString("operationId"),
                            revision,
                            phase,
                            original == null ? null : WorkloadClaimDocuments.readPipeline(original),
                            result == null ? null : new Result(result.getBoolean("created")));
            if (!row(decoded, storedModel(value).orElse(null)).equals(value)) throw unreadable();
            return decoded;
        } catch (IllegalArgumentException | ClassCastException | NullPointerException bad) {
            throw unreadable();
        }
    }

    private static TapstateException fenced() {
        return new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
    }

    private static TapstateException rebuild(PipelineIntentScope scope) {
        return new TapstateException(
                IoError.PIPELINE_STATE_REBUILD_REQUIRED,
                Map.of("pipeline", scope.pipelineId()),
                null);
    }

    private static TapstateException unreadable() {
        return new TapstateException(
                IoError.DOCUMENT_UNREADABLE,
                Map.of("id", "sink-preparation", "field", "preparation"),
                null);
    }
}
