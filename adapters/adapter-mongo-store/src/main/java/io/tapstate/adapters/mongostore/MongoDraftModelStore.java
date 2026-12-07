package io.tapstate.adapters.mongostore;

import com.mongodb.ErrorCategory;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.ReturnDocument;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.DraftModelStore;
import io.tapstate.spi.store.IoError;
import org.bson.Document;
import org.bson.types.MaxKey;
import org.bson.types.MinKey;

import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;

/** BSON document keys keep edit snapshots out of runtime history and its pipeline-prefix cleanup. */
final class MongoDraftModelStore implements DraftModelStore {
    private static final int KEYS_PER_QUERY = 128;
    private static final com.mongodb.TransactionOptions TRANSACTION = com.mongodb.TransactionOptions.builder()
            .readConcern(com.mongodb.ReadConcern.SNAPSHOT).writeConcern(com.mongodb.WriteConcern.MAJORITY).build();
    private static final long RETENTION_MILLIS = java.time.Duration.ofDays(7).toMillis();
    private final MongoCacheMetadataAccess cache;
    private final MongoClient legacy;
    private final MongoCollection<Document> rows;

    MongoDraftModelStore(MongoCacheMetadataAccess cache) {
        this.cache = Objects.requireNonNull(cache);
        this.legacy = null;
        this.rows = cache.collection;
    }

    MongoDraftModelStore(MongoClient client, MongoCollection<Document> rows) {
        this.cache = null;
        this.legacy = Objects.requireNonNull(client);
        this.rows = Objects.requireNonNull(rows);
    }

    @Override public Optional<Refresh> current(String pipelineId) {
        return access(false, session -> current(session, pipelineId));
    }

    private Optional<Refresh> current(ClientSession session, String pipeline) {
        return head(session, pipeline).map(Head::refresh);
    }

    private record Head(Refresh refresh, boolean sealed) {}

    private Optional<Head> head(ClientSession session, String pipeline) {
        Document row = rows.find(session, new Document("_id", scope("editHead", pipeline))).first();
        return row == null ? Optional.empty() : Optional.of(readHead(row, pipeline));
    }

    private Head readHead(Document row, String pipeline) {
        requireScope(row, pipeline);
        try {
            return new Head(new Refresh(row.getLong("revision"), UUID.fromString(row.getString("generation")),
                    row.getString("plan")), Boolean.TRUE.equals(row.get("manifestReady")));
        } catch (IllegalArgumentException | ClassCastException | NullPointerException error) {
            throw invalid(pipeline);
        }
    }

    @Override public boolean begin(String pipeline, Refresh previous, Refresh next) {
        Objects.requireNonNull(next);
        if (next.retired() || previous != null && (next.revision() < previous.revision()
                || previous.retired() && next.revision() == previous.revision()
                || previous.generation().equals(next.generation()))) {
            return false;
        }
        return replaceHead(pipeline, previous, next);
    }

    @Override public boolean retire(String pipeline, long revision) {
        var prior = current(pipeline).orElse(null);
        if (prior != null && prior.revision() > revision) return true;
        var fence = Refresh.retired(revision);
        return fence.equals(prior) || replaceHead(pipeline, prior, fence);
    }

    private boolean replaceHead(String pipeline, Refresh previous, Refresh next) {
        Document key = scope("editHead", pipeline);
        var data = new Document("_id", key).append("revision", next.revision()).append("generation", next.generation().toString())
                .append("plan", next.planFingerprint());
        return replace(previous == null ? null : new Document("_id", key).append("revision", previous.revision())
                .append("generation", previous.generation().toString()), data, session -> true);
    }

    @Override public boolean pruneProgress(String pipeline) {
        // Only the natural document-key interval for this Pipeline and CACHE owner is eligible.
        // Exclude the complete current-generation interval in the index, even for a very wide draft.
        record Obsolete(Refresh head, List<Document> keys) {}
        var page = access(false, session -> {
            var head = current(session, pipeline);
            if (head.isEmpty()) return new Obsolete(null, List.of());
            var first = scope("editProgress", pipeline).append("generation", new MinKey()).append("slot", new MinKey());
            var last = scope("editProgress", pipeline).append("generation", new MaxKey()).append("slot", new MaxKey());
            var current = head.orElseThrow();
            var before = new Document("$gte", first).append("$lt", progressKey(pipeline, current, new MinKey()));
            var after = new Document("$gt", progressKey(pipeline, current, new MaxKey())).append("$lte", last);
            var filter = new Document("$or", List.of(new Document("_id", before), new Document("_id", after)));
            var keys = new ArrayList<Document>();
            try (var cursor = rows.find(session, filter).projection(new Document("_id", 1).append("cacheScope", 1))
                    .sort(new Document("_id", 1)).limit(KEYS_PER_QUERY).iterator()) {
                while (cursor.hasNext()) {
                    var row = cursor.next();
                    requireScope(row, pipeline);
                    keys.add(row.get("_id", Document.class));
                }
            }
            return new Obsolete(current, keys);
        });
        var stale = page.keys();
        var retired = page.head() != null && page.head().retired();
        if (stale.isEmpty()) return retired && pruneRetiredModels(pipeline, page.head());
        access(true, session -> {
            var current = current(session, pipeline);
            if (current.isEmpty()) return null;
            var generation = current.orElseThrow().generation().toString();
            var keys = stale.stream().filter(key -> !generation.equals(key.getString("generation"))).toList();
            if (!keys.isEmpty()) {
                var filter = new Document("_id", new Document("$in", keys));
                if (cache != null) filter.append("cacheScope", cache.scopeDocument());
                rows.deleteMany(session, filter);
            }
            return null;
        });
        return stale.size() == KEYS_PER_QUERY || retired && pruneRetiredModels(pipeline, page.head());
    }

    @Override public boolean sealManifest(String pipeline, Refresh generation) {
        if (generation.retired()) return false;
        var filter = new Document("_id", scope("editHead", pipeline)).append("revision", generation.revision())
                .append("generation", generation.generation().toString());
        return access(true, session -> rows.updateOne(session, filter,
                new Document("$set", new Document("manifestReady", true))).getMatchedCount() == 1);
    }

    private Document modelRange(Object firstPipeline, Object lastPipeline) {
        var low = new Document("kind", "editModel").append("pipeline", firstPipeline).append("id", new MinKey());
        var high = new Document("kind", "editModel").append("pipeline", lastPipeline).append("id", new MaxKey());
        var filter = new Document("_id", new Document("$gte", low).append("$lt", high));
        if (cache != null) filter.append("cacheScope", cache.scopeDocument());
        return filter;
    }

    private boolean pruneRetiredModels(String pipeline, Refresh fence) {
        var filter = modelRange(pipeline, pipeline).append("$or", List.of(
                new Document("editRevision", new Document("$exists", false)),
                new Document("editRevision", new Document("$lte", fence.revision()))));
        var ids = access(false, session -> rows.find(session, filter).projection(new Document("_id", 1))
                .sort(new Document("_id", 1)).limit(KEYS_PER_QUERY).map(row -> row.get("_id", Document.class))
                .into(new ArrayList<>()));
        if (ids.isEmpty()) return false;
        access(true, session -> {
            // Compete with recreation on the head in the same transaction as payload removal.
            var compare = new Document("_id", scope("editHead", pipeline)).append("revision", fence.revision())
                    .append("generation", fence.generation().toString());
            if (rows.updateOne(session, compare, new Document("$inc", new Document("cleanupPage", 1L))).getMatchedCount() == 1) {
                rows.deleteMany(session, new Document(filter).append("_id", new Document("$in", ids)));
            }
            return null;
        });
        return ids.size() == KEYS_PER_QUERY;
    }

    /** Inspect only edit headers. Age uses Mongo time and no model JSON travels through maintenance. */
    private List<Document> modelHeaders(ClientSession session, Document filter) {
        var cutoff = new Document("$subtract", List.of("$$NOW", RETENTION_MILLIS));
        var time = new Document("$ifNull", List.of("$completedAt", "$calculation.until"));
        var expired = new Document("$and", List.of(new Document("$eq", List.of(new Document("$type", time), "date")),
                new Document("$lte", List.of(time, cutoff))));
        var projection = new Document("editModel.node", 1).append("editModel.table", 1).append("editModel.stream", 1)
                .append("editModel.input", 1).append("editModelType", new Document("$type", "$editModel"))
                .append("completedAt", 1).append("calculation.until", 1).append("cacheScope", 1).append("expired", expired);
        return rows.aggregate(session, List.of(new Document("$match", filter), new Document("$sort", new Document("_id", 1)),
                new Document("$limit", KEYS_PER_QUERY), new Document("$project", projection))).into(new ArrayList<>());
    }

    record ModelHeader(Output output, String input) {}

    private record SlotCandidate(Document row, String modelId, String input) {}

    static Document keyDocument(Document row) {
        try {
            var key = row.get("_id", Document.class);
            if (key == null || key.getString("pipeline") == null || key.getString("id") == null) {
                throw invalid("editModel");
            }
            return key;
        } catch (ClassCastException error) {
            throw invalid("editModel");
        }
    }

    static ModelHeader readModelHeader(Document row, String pipeline) {
        String type = row.getString("editModelType");
        if ("missing".equals(type)) return null;
        if (!"object".equals(type)) throw invalid(pipeline);
        try {
            var model = row.get("editModel", Document.class);
            var output = new Output(model.getString("node"), model.getString("table"), model.getString("stream"));
            String input = model.getString("input");
            if (input == null || input.isBlank()) throw invalid(pipeline);
            return new ModelHeader(output, input);
        } catch (IllegalArgumentException | ClassCastException | NullPointerException error) {
            throw invalid(pipeline);
        }
    }

    /** Compare all candidate slots to the current manifests within this store observation. */
    private List<Document> collectible(ClientSession session, List<Document> page) {
        var headKeys = new java.util.LinkedHashSet<Document>();
        for (var row : page) {
            var key = keyDocument(row);
            String pipeline = key.getString("pipeline");
            requireScope(row, pipeline);
            if (!key(pipeline, key.getString("id")).equals(key)) throw invalid(pipeline);
            var header = readModelHeader(row, pipeline);
            if (header != null && Boolean.TRUE.equals(row.get("expired"))) {
                headKeys.add(scope("editHead", pipeline));
            }
        }
        var heads = new LinkedHashMap<String, Head>();
        if (!headKeys.isEmpty()) {
            try (var cursor = rows.find(session, new Document("_id", new Document("$in", List.copyOf(headKeys)))).iterator()) {
                while (cursor.hasNext()) {
                    var row = cursor.next();
                    String pipeline = row.get("_id", Document.class).getString("pipeline");
                    heads.put(pipeline, readHead(row, pipeline));
                }
            }
        }
        var slots = new LinkedHashMap<Document, List<SlotCandidate>>();
        var removable = new ArrayList<Document>();
        for (var row : page) {
            var key = keyDocument(row);
            String pipeline = key.getString("pipeline");
            var header = readModelHeader(row, pipeline);
            if (header != null && row.get("completedAt") == null) {
                removable.add(row); // Older records get a full retention period on first observation.
                continue;
            }
            if (!Boolean.TRUE.equals(row.get("expired"))) continue;
            removable.add(row);
            if (header == null) continue;
            var head = heads.get(pipeline);
            if (head != null && !head.refresh().retired()) {
                if (!head.sealed()) {
                    // A new generation can still announce an unchanged slot. Retain it until the complete manifest exists.
                    removable.removeLast();
                    continue;
                }
                slots.computeIfAbsent(progressKey(pipeline, head.refresh(), output(header.output())), ignored -> new ArrayList<>())
                        .add(new SlotCandidate(row, key.getString("id"), header.input()));
            }
        }
        if (!slots.isEmpty()) {
            try (var cursor = rows.find(session, new Document("_id", new Document("$in", List.copyOf(slots.keySet()))))
                    .projection(new Document("modelId", 1).append("input", 1).append("phase", 1).append("cacheScope", 1)).iterator()) {
                while (cursor.hasNext()) {
                    var current = cursor.next();
                    var key = current.get("_id", Document.class);
                    String pipeline = key.getString("pipeline");
                    requireScope(current, pipeline);
                    String protectedId;
                    String phase;
                    String currentInput;
                    try {
                        protectedId = current.getString("modelId");
                        phase = current.getString("phase");
                        currentInput = current.getString("input");
                    } catch (ClassCastException error) {
                        throw invalid(pipeline);
                    }
                    var pending = Phase.QUEUED.name().equals(phase) || Phase.DERIVING.name().equals(phase);
                    for (var candidate : slots.get(key)) {
                        if (candidate.modelId().equals(protectedId)
                                || pending && candidate.input().equals(currentInput)) {
                            removable.remove(candidate.row());
                        }
                    }
                }
            }
        }
        return removable;
    }

    @Override public SweepCursor sweepExpired(SweepCursor after) {
        var filter = modelRange(new MinKey(), new MaxKey());
        if (after != null) {
            var range = filter.get("_id", Document.class);
            range.remove("$gte");
            range.append("$gt", key(after.pipeline(), after.modelId()));
        }
        record Page(SweepCursor next, List<Document> candidates) {}
        var page = access(false, session -> {
            var headers = modelHeaders(session, filter);
            if (headers.isEmpty()) return new Page(null, List.of());
            var last = keyDocument(headers.getLast());
            var next = headers.size() < KEYS_PER_QUERY ? null : new SweepCursor(last.getString("pipeline"), last.getString("id"));
            return new Page(next, collectible(session, headers).stream().map(row -> row.get("_id", Document.class)).toList());
        });
        if (!page.candidates().isEmpty()) access(true, session -> {
            var selected = new Document("_id", new Document("$in", page.candidates()));
            if (cache != null) selected.append("cacheScope", cache.scopeDocument());
            var remove = new ArrayList<Document>();
            var date = new ArrayList<Document>();
            for (var row : collectible(session, modelHeaders(session, selected))) {
                if ("object".equals(row.getString("editModelType")) && row.get("completedAt") == null) date.add(row.get("_id", Document.class));
                else remove.add(row.get("_id", Document.class));
            }
            if (!date.isEmpty()) rows.updateMany(session, new Document("_id", new Document("$in", date)),
                    new Document("$currentDate", new Document("completedAt", true)));
            if (!remove.isEmpty()) {
                // Native CACHE already serializes metadata writes on its admission fence. In the legacy
                // store, writing the observed heads makes a concurrent generation change retry the sweep.
                if (legacy != null) {
                    var heads = remove.stream().map(key -> scope("editHead", key.getString("pipeline"))).distinct().toList();
                    rows.updateMany(session, new Document("_id", new Document("$in", heads)),
                            new Document("$inc", new Document("cleanupPage", 1L)));
                }
                rows.deleteMany(session, new Document("_id", new Document("$in", remove)));
            }
            return null;
        });
        return page.next();
    }

    @Override public boolean recordProgress(String pipeline, Refresh generation, UUID previousVersion, Progress next) {
        if (generation.retired()) return false;
        if (next.version().equals(previousVersion)) throw new IllegalArgumentException("each transition needs a new version");
        Document key = progressKey(pipeline, generation, output(next.output()));
        var row = new Document("_id", key).append("input", next.inputFingerprint()).append("version", next.version().toString())
                .append("phase", next.phase().name()).append("modelId", next.modelId()).append("diagnostic", next.diagnostic())
                .append("leaseUntil", next.leaseUntil() == null ? null : Date.from(next.leaseUntil()));
        return replace(previousVersion == null ? null : new Document("_id", key).append("version", previousVersion.toString()),
                row, session -> {
                    if (!admitProgress(session, pipeline, generation)) return false;
                    if (next.phase() == Phase.READY) {
                        var query = new Document("_id", key(pipeline, next.modelId())).append("editModel.input", next.inputFingerprint())
                                .append("editModel.node", next.output().node()).append("editModel.stream", next.output().stream())
                                .append("editModel.table", next.output().table());
                        // A concurrent collector deleting this same snapshot must conflict with publication.
                        if (cache != null) query.append("cacheScope", cache.scopeDocument());
                        var touch = new Document("$set", new Document("lastPublication", next.version().toString()))
                                .append("$max", new Document("editRevision", generation.revision()));
                        if (rows.updateOne(session, query, touch).getMatchedCount() == 0) throw invalid(pipeline);
                    }
                    return true;
                });
    }

    private boolean admitProgress(ClientSession session, String pipeline, Refresh generation) {
        if (cache != null) return current(session, pipeline).filter(generation::equals).isPresent();
        // Legacy snapshot reads cannot conflict with a concurrent begin or retire. Take the
        // same head write as cleanup, but only if this exact generation still owns the slot.
        var head = new Document("_id", scope("editHead", pipeline)).append("revision", generation.revision())
                .append("generation", generation.generation().toString()).append("plan", generation.planFingerprint());
        return rows.updateOne(session, head, new Document("$inc", new Document("cleanupPage", 1L))).getMatchedCount() == 1;
    }

    private boolean replace(Document compare, Document row, Function<ClientSession, Boolean> admitted) {
        var data = cache == null ? row : cache.stamp(row);
        try {
            return access(true, session -> {
                if (!admitted.apply(session)) return false;
                if (compare != null) return rows.replaceOne(session, compare, data).getMatchedCount() == 1;
                return insertIfMissing(session, new Document("_id", data.get("_id")), data);
            });
        } catch (ConcurrentInsert conflict) {
            return false;
        }
    }

    @Override public List<Progress> progress(String pipeline, Refresh generation, Set<Output> outputs) {
        return access(false, session -> {
            if (current(session, pipeline).filter(generation::equals).isEmpty()) return List.of();
            var result = new ArrayList<Progress>();
            if (outputs.isEmpty()) {
                var range = new Document("$gte", progressKey(pipeline, generation, new MinKey()))
                        .append("$lte", progressKey(pipeline, generation, new MaxKey()));
                collectProgress(session, pipeline, new Document("_id", range), result);
            } else {
                var keys = outputs.stream().map(item -> progressKey(pipeline, generation, output(item))).toList();
                for (int i = 0; i < keys.size(); i += KEYS_PER_QUERY) {
                    var page = keys.subList(i, Math.min(i + KEYS_PER_QUERY, keys.size()));
                    collectProgress(session, pipeline, new Document("_id", new Document("$in", page)), result);
                }
            }
            return List.copyOf(result);
        });
    }

    @Override public Optional<ReadView> readNodes(String pipeline, long revision, Set<String> nodes, String table) {
        var ids = List.copyOf(nodes);
        return access(false, session -> {
            var current = head(session, pipeline).filter(head -> !head.refresh().retired() && head.refresh().revision() == revision);
            if (current.isEmpty()) return Optional.empty();
            var head = current.orElseThrow();
            var generation = head.refresh();
            var result = new ArrayList<Progress>();
            for (int i = 0; i < ids.size(); i += KEYS_PER_QUERY) {
                var ranges = new ArrayList<Document>();
                for (String node : ids.subList(i, Math.min(i + KEYS_PER_QUERY, ids.size()))) {
                    var low = new Document("node", node).append("table", table == null ? new MinKey() : table).append("stream", new MinKey());
                    var high = new Document("node", node).append("table", table == null ? new MaxKey() : table).append("stream", new MaxKey());
                    ranges.add(new Document("_id", new Document("$gte", progressKey(pipeline, generation, low))
                            .append("$lte", progressKey(pipeline, generation, high))));
                    if (table != null) {
                        // A branch can report a missing source before discovering its final table.
                        var unresolved = progressKey(pipeline, generation, output(new Output(node, null, null)));
                        ranges.add(new Document("_id", unresolved));
                    }
                }
                collectProgress(session, pipeline, new Document("$or", ranges), result);
            }
            var keys = new LinkedHashMap<Document, String>();
            for (var row : result) {
                if (row.modelId() != null) keys.put(key(pipeline, row.modelId()), row.modelId());
            }
            var models = lookup(session, pipeline, keys, "editModel", new Document("editStageV1", 0), (id, row) -> decode(pipeline, id, row));
            if (keys.size() != models.size()) throw invalid(pipeline);
            return Optional.of(new ReadView(generation, head.sealed(), result, models));
        });
    }

    private void collectProgress(ClientSession session, String pipeline, Document query, List<Progress> result) {
        try (var cursor = rows.find(session, query).batchSize(64).iterator()) {
            while (cursor.hasNext()) {
                var row = cursor.next();
                requireScope(row, pipeline);
                try {
                    var slot = row.get("_id", Document.class).get("slot", Document.class);
                    var output = new Output(slot.getString("node"), slot.getString("table"), slot.getString("stream"));
                    var lease = row.getDate("leaseUntil");
                    result.add(new Progress(output, row.getString("input"), UUID.fromString(row.getString("version")),
                            Phase.valueOf(row.getString("phase")), row.getString("modelId"), row.getString("diagnostic"),
                            lease == null ? null : lease.toInstant()));
                } catch (IllegalArgumentException | ClassCastException | NullPointerException error) {
                    throw invalid(pipeline);
                }
            }
        }
    }

    private Document scope(String kind, String pipeline) {
        var key = new Document("kind", kind).append("pipeline", Objects.requireNonNull(pipeline));
        return cache == null ? key : key.append("owner", cache.scopeDocument());
    }

    private Document progressKey(String pipeline, Refresh generation, Object slot) {
        return scope("editProgress", pipeline).append("generation", generation.generation().toString()).append("slot", slot);
    }

    private static Document output(Output output) {
        return new Document("node", output.node()).append("table", output.table()).append("stream", output.stream());
    }

    private static Document body(Snapshot model) {
        return new Document("node", model.node()).append("stream", model.stream()).append("table", model.targetTable())
                .append("input", model.inputFingerprint()).append("rule", model.ruleVersion()).append("model", model.modelJson());
    }

    @Override public Claim claim(String pipelineId, long revision, String id, UUID attempt, java.time.Duration lease) {
        if (revision < 1) throw new IllegalArgumentException("positive draft revision required");
        if (lease.toMillis() < 1) throw new IllegalArgumentException("positive model lease required");
        var identity = new Document("_id", key(pipelineId, id));
        if (cache != null) identity.append("cacheScope", cache.scopeDocument());
        var available = new Document("$and", List.of(missing("editModel"), new Document("$or", List.of(
                missing("calculation"), new Document("$lte", List.of("$calculation.until", "$$NOW"))))));
        var work = new Document("attempt", attempt.toString()).append("until",
                new Document("$add", List.of("$$NOW", lease.toMillis())));
        var set = new Document("calculation", new Document("$cond", List.of(available, work, "$calculation")));
        // A newer request can reuse the immutable model before its generation head is installed.
        set.append("editRevision", new Document("$max", List.of("$editRevision", revision)));
        var projection = new Document("editModel.rule", 1).append("calculation", 1).append("cacheScope", 1);
        for (int attemptCount = 0; attemptCount < 32; attemptCount++) {
            try {
                return access(true, session -> {
                    var head = claimHead(session, pipelineId);
                    if (head != null && (head.revision() > revision || head.retired() && head.revision() == revision)) {
                        return Claim.SUPERSEDED;
                    }
                    Document row;
                    try {
                        row = rows.findOneAndUpdate(session, identity, List.of(new Document("$set", set)),
                                new FindOneAndUpdateOptions().upsert(true).returnDocument(ReturnDocument.AFTER).projection(projection));
                    } catch (com.mongodb.MongoWriteException conflict) {
                        if (conflict.getError().getCode() == 11000) throw new ConcurrentInsert();
                        throw conflict;
                    } catch (com.mongodb.MongoCommandException conflict) {
                        if (conflict.getErrorCode() == 11000) throw new ConcurrentInsert();
                        throw conflict;
                    }
                    return claimState(pipelineId, attempt, row);
                });
            } catch (HeadConflict headRace) {
                java.util.concurrent.locks.LockSupport.parkNanos(1_000_000L);
                if (Thread.currentThread().isInterrupted()) return Claim.BUSY;
            } catch (ConcurrentInsert race) {
                // The winner may already have completed or released the model. Retry through admission
                // before reporting READY so retirement cannot remove a model still stamped with an old revision.
                return Claim.BUSY;
            }
        }
        return Claim.BUSY;
    }

    private Refresh claimHead(ClientSession session, String pipeline) {
        if (cache != null) return current(session, pipeline).orElse(null);
        // Legacy transactions have no CACHE admission fence. Write the same key as retirement
        // even for a candidate whose saved generation has not arrived yet.
        var key = new Document("_id", scope("editHead", pipeline));
        Document previous;
        try {
            previous = rows.findOneAndUpdate(session, key, new Document("$inc", new Document("cleanupPage", 1L)),
                    new FindOneAndUpdateOptions().upsert(true).returnDocument(ReturnDocument.BEFORE));
        } catch (com.mongodb.MongoWriteException conflict) {
            if (conflict.getError().getCode() == 11000) throw new HeadConflict();
            throw conflict;
        } catch (com.mongodb.MongoCommandException conflict) {
            if (conflict.getErrorCode() == 11000) throw new HeadConflict();
            throw conflict;
        }
        if (previous != null) return readHead(previous, pipeline).refresh();
        // The temporary lock must never become a visible generation.
        rows.deleteOne(session, key);
        return null;
    }

    private static Document missing(String field) {
        return new Document("$eq", List.of(new Document("$type", "$" + field), "missing"));
    }

    private Claim claimState(String pipeline, UUID attempt, Document row) {
        requireScope(row, pipeline);
        if (row.get("editModel") instanceof Document ready && ready.get("rule") instanceof Integer) return Claim.READY;
        if (row.get("calculation") instanceof Document work && work.get("until") instanceof Date
                && work.get("attempt") instanceof String holder) {
            return attempt.toString().equals(holder) ? Claim.ACQUIRED : Claim.BUSY;
        }
        throw invalid(pipeline);
    }

    private Document held(String pipeline, String id, UUID attempt) {
        var filter = new Document("_id", key(pipeline, id)).append("calculation.attempt", attempt.toString())
                .append("editModel", new Document("$exists", false));
        if (cache != null) filter.append("cacheScope", cache.scopeDocument());
        return filter;
    }

    @Override public boolean renew(String pipeline, String id, UUID attempt, java.time.Duration lease) {
        if (lease.toMillis() < 1) throw new IllegalArgumentException("positive model lease required");
        var until = new Document("$add", List.of("$$NOW", lease.toMillis()));
        var deadline = new Document("$max", List.of("$calculation.until", until));
        var update = new Document("$set", new Document("calculation.until", deadline));
        return access(true, session -> rows.updateOne(session, held(pipeline, id, attempt), List.of(update))
                .getMatchedCount() == 1);
    }

    @Override public boolean complete(String pipeline, Snapshot model, UUID attempt) {
        return complete(pipeline, model, attempt, null);
    }

    @Override public boolean complete(String pipeline, Snapshot model, UUID attempt, String stateJson) {
        var values = new Document("editModel", body(model));
        int available = publicationBudget(pipeline, model);
        // A checkpoint is expendable. Reserve its BSON field overhead before adding the payload.
        if (stateJson != null && (long) stateJson.length() * 3 + STAGE_OVERHEAD <= available
                && ((long) model.modelJson().length() + stateJson.length()) * 3 < 15L * 1024 * 1024) {
            values.append("editStageV1", stateJson);
        }
        var change = new Document("$set", values).append("$unset", new Document("calculation", ""))
                .append("$currentDate", new Document("completedAt", true));
        return access(true, session -> rows.updateOne(session, held(pipeline, model.modelId(), attempt), change).getMatchedCount() == 1);
    }

    @Override public boolean release(String pipeline, String id, UUID attempt) {
        return access(true, session -> rows.deleteOne(session, held(pipeline, id, attempt)).getDeletedCount() == 1);
    }

    private static final int STAGE_OVERHEAD = MongoConnectionDiagnostic.bsonSize(new Document("editStageV1", ""))
            - MongoConnectionDiagnostic.bsonSize(new Document());

    // Include the fields added by READY before accepting a snapshot that later reads will reuse.
    // Size only the metadata on the common path. BSON strings need at most three bytes per UTF-16 unit.
    private int publicationBudget(String pipeline, Snapshot model) {
        var envelope = new Document("_id", key(pipeline, model.modelId()))
                .append("editModel", body(model).append("model", ""))
                .append("completedAt", new Date()).append("editRevision", 1L)
                .append("lastPublication", new UUID(0, 0).toString());
        int remaining = 16 * 1024 * 1024 - MongoConnectionDiagnostic.bsonSize(cache == null ? envelope : cache.stamp(envelope));
        long upper = (long) model.modelJson().length() * 3;
        if (upper <= remaining) return remaining - (int) upper;
        int bytes = model.modelJson().getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
        if (bytes > remaining) throw new TapstateException(IoError.DOCUMENT_TOO_LARGE, Map.of("id", pipeline), null);
        return remaining - bytes;
    }

    @Override public void put(String pipelineId, Snapshot model) {
        publicationBudget(pipelineId, model);
        Document key = key(pipelineId, model.modelId());
        var body = body(model);
        var expected = new Document("_id", key).append("editModel", body);
        if (cache != null) expected = cache.stamp(expected);
        Document stored = new Document(expected).append("completedAt", new Date());
        Document identical = expected;
        var filter = new Document("_id", key);
        try {
            access(true, session -> {
                if (!insertIfMissing(session, filter, stored) && rows.find(session, identical).projection(new Document("_id", 1)).first() == null) {
                    throw invalid(pipelineId);
                }
                return null;
            });
        } catch (ConcurrentInsert conflict) {
            if (!model.equals(get(pipelineId, Set.of(model.modelId())).get(model.modelId()))) throw invalid(pipelineId);
        }
    }

    private static final class ConcurrentInsert extends RuntimeException {}

    private static final class HeadConflict extends RuntimeException {}

    private boolean insertIfMissing(ClientSession session, Document key, Document row) {
        try {
            return rows.updateOne(session, key, new Document("$setOnInsert", row), new UpdateOptions().upsert(true))
                    .getUpsertedId() != null;
        } catch (com.mongodb.MongoWriteException error) {
            // Abort the transaction before inspecting a winning insert. Other unique constraints remain errors.
            var details = error.getError().getDetails();
            if (ErrorCategory.fromErrorCode(error.getCode()) == ErrorCategory.DUPLICATE_KEY
                    && details != null && details.getDocument("keyPattern", new org.bson.BsonDocument())
                            .keySet().equals(Set.of("_id"))) throw new ConcurrentInsert();
            throw error;
        }
    }

    private void requireScope(Document row, String id) {
        if (cache != null && !cache.inScope(row, id)) throw invalid(id);
    }

    @Override public Set<String> existing(String pipelineId, Set<String> modelIds) {
        return lookup(pipelineId, modelIds, "editModel", new Document("_id", 1).append("cacheScope", 1), (id, row) -> id).keySet();
    }

    @Override public Map<String, Snapshot> get(String pipelineId, Set<String> modelIds) {
        return lookup(pipelineId, modelIds, "editModel", new Document("editStageV1", 0), (id, row) -> decode(pipelineId, id, row));
    }

    @Override public Map<String, SavedStage> stages(String pipelineId, Set<String> modelIds) {
        var projection = new Document("cacheScope", 1).append("editStageV1", 1).append("editModel.model", 1);
        return lookup(pipelineId, modelIds, "editStageV1", projection, (id, row) -> decodeStage(pipelineId, row));
    }

    private static SavedStage decodeStage(String pipeline, Document row) {
        try {
            var data = row.get("editModel", Document.class);
            String model = data.getString("model");
            String stage = row.getString("editStageV1");
            if (model == null || stage == null) throw invalid(pipeline);
            return new SavedStage(model, stage);
        } catch (IllegalArgumentException | ClassCastException | NullPointerException error) {
            throw invalid(pipeline);
        }
    }

    private <T> Map<String, T> lookup(String pipelineId, Set<String> modelIds, String field, Document projection,
            java.util.function.BiFunction<String, Document, T> decode) {
        if (modelIds.isEmpty()) return Map.of();
        var requested = new LinkedHashMap<Document, String>();
        for (String id : modelIds) requested.put(key(pipelineId, id), id);
        return access(false, session -> lookup(session, pipelineId, requested, field, projection, decode));
    }

    private <T> Map<String, T> lookup(ClientSession session, String pipelineId, Map<Document, String> requested,
            String field, Document projection, java.util.function.BiFunction<String, Document, T> decode) {
        var result = new LinkedHashMap<String, T>();
        var keys = new ArrayList<>(requested.keySet());
        for (int i = 0; i < keys.size(); i += KEYS_PER_QUERY) {
            List<Document> page = keys.subList(i, Math.min(i + KEYS_PER_QUERY, keys.size()));
            var filter = new Document("_id", new Document("$in", page)).append(field, new Document("$exists", true));
            try (var cursor = rows.find(session, filter).projection(projection).batchSize(64).iterator()) {
                while (cursor.hasNext()) {
                    var row = cursor.next();
                    var id = requested.get(row.get("_id"));
                    if (id == null || cache != null && !cache.inScope(row, id)) throw invalid(pipelineId);
                    result.put(id, decode.apply(id, row));
                }
            }
        }
        return Map.copyOf(result);
    }

    private static Snapshot decode(String pipeline, String id, Document row) {
        try {
            var data = row.get("editModel", Document.class);
            return new Snapshot(id, data.getString("node"), data.getString("stream"), data.getString("table"),
                    data.getString("input"), data.getInteger("rule"), data.getString("model"));
        } catch (IllegalArgumentException | ClassCastException | NullPointerException error) {
            throw invalid(pipeline);
        }
    }

    private Document key(String pipelineId, String id) {
        var key = new Document("kind", "editModel").append("pipeline", Objects.requireNonNull(pipelineId))
                .append("id", Objects.requireNonNull(id));
        return cache == null ? key : key.append("owner", cache.scopeDocument());
    }

    private <T> T access(boolean write, Function<ClientSession, T> operation) {
        if (cache != null) return write ? cache.write(operation) : cache.read(operation);
        return StoreIo.call(() -> {
            try (var session = legacy.startSession()) {
                return session.withTransaction(() -> operation.apply(session), TRANSACTION);
            }
        });
    }

    private static TapstateException invalid(String pipelineId) {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", pipelineId, "field", "editModel"), null);
    }
}
