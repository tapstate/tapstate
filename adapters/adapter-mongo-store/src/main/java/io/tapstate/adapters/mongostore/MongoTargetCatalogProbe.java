package io.tapstate.adapters.mongostore;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.MongoCommandException;
import com.mongodb.ReadPreference;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import org.bson.Document;
import org.bson.types.MinKey;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Read-only MongoDB catalog fallback used when a server rejects {@code $listCatalog} (for example,
 * managed Atlas tiers or least-privilege database roles).
 *
 * <p>Uses only standard read commands via {@link MongoDatabase#runCommand} ({@code listCollections},
 * {@code hello}, {@code aggregate($collStats)}, {@code listIndexes}, and {@code explain}) and never
 * takes a collection handle or mutates target state. Any missing, ambiguous, sharded, multikey, or
 * restricted proof fails closed by returning an empty list or omitting {@code multikey}.
 */
public final class MongoTargetCatalogProbe {

    private static final Logger LOG = LoggerFactory.getLogger(MongoTargetCatalogProbe.class);
    private static final int MAX_CURSOR_ROUNDS = 64;
    private static final int CONNECT_TIMEOUT_SECONDS = 10;
    private static final int READ_TIMEOUT_SECONDS = 15;

    private MongoTargetCatalogProbe() { }

    record ResolvedTarget(ConnectionString connectionString, String database, boolean enableSsl) { }

    /**
     * Reads normalized catalog rows for {@code table} using the connector's connection settings.
     * Returns an empty list whenever complete safety metadata cannot be proven.
     */
    public static List<Map<Object, Object>> read(Map<String, Object> connectionSettings, String table) {
        if (connectionSettings == null || table == null || table.isBlank() || table.startsWith("system.")) {
            return List.of();
        }
        ResolvedTarget resolved = resolveTarget(connectionSettings);
        if (resolved == null) {
            return List.of();
        }
        MongoClientSettings.Builder builder = MongoClientSettings.builder()
                .applyConnectionString(resolved.connectionString())
                .readPreference(ReadPreference.primary())
                .applyToClusterSettings(cluster ->
                        cluster.serverSelectionTimeout(CONNECT_TIMEOUT_SECONDS, TimeUnit.SECONDS))
                .applyToSocketSettings(socket -> socket
                        .connectTimeout(CONNECT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                        .readTimeout(READ_TIMEOUT_SECONDS, TimeUnit.SECONDS))
                .applyToConnectionPoolSettings(pool -> pool.maxSize(2).minSize(0));
        if (resolved.enableSsl()) {
            builder.applyToSslSettings(ssl -> ssl.enabled(true));
        }
        try (MongoClient client = MongoClients.create(builder.build())) {
            return readFromDatabase(client.getDatabase(resolved.database()), table);
        } catch (RuntimeException failure) {
            if (failure instanceof MongoCommandException command) {
                LOG.debug("Fallback MongoDB catalog probe declined for table {} (code={})",
                        table, command.getErrorCode());
            } else {
                LOG.debug("Fallback MongoDB catalog probe declined for table {} ({})",
                        table, failure.getClass().getSimpleName());
            }
            return List.of();
        }
    }

    static List<Map<Object, Object>> readFromDatabase(MongoDatabase db, String table) {
        List<Document> collections = drainCursor(db,
                db.runCommand(new Document("listCollections", 1).append("filter", new Document("name", table))),
                "$cmd.listCollections");
        if (collections.size() != 1) {
            return List.of();
        }
        Document collectionDoc = collections.getFirst();
        if (!"collection".equals(collectionDoc.getString("type"))) {
            return List.of();
        }
        Document options = collectionDoc.get("options", Document.class);
        Document safeOptions = options == null ? new Document() : options;

        Document hello = db.runCommand(new Document("hello", 1));
        boolean isMongos = "isdbgrid".equals(hello.get("msg"));

        List<Document> statsRows = drainCursor(db,
                db.runCommand(new Document("aggregate", table)
                        .append("pipeline", List.of(new Document("$collStats", new Document("storageStats", new Document()))))
                        .append("cursor", new Document())),
                table);
        if (statsRows.size() != 1) {
            return List.of();
        }
        Document storageStats = statsRows.getFirst().get("storageStats", Document.class);
        if (storageStats == null) {
            return List.of();
        }
        Set<String> building = extractBuildingIndexes(storageStats);
        if (building == null) {
            return List.of();
        }

        List<Document> indexSpecs = drainCursor(db, db.runCommand(new Document("listIndexes", table)), table);
        if (indexSpecs.isEmpty()) {
            return List.of();
        }

        boolean simpleCollection = isSimpleCollation(safeOptions.get("collation"));
        Map<String, Boolean> multiKeyByIndex = new LinkedHashMap<>();
        if (simpleCollection) {
            for (Document spec : indexSpecs) {
                String name = spec.getString("name");
                if (name == null || building.contains(name)) {
                    continue;
                }
                if (!isIdentityOrUnique(spec) || !isExplainableUniqueSpec(spec)) {
                    continue;
                }
                String firstField = firstKeyField(spec);
                if (firstField == null) {
                    continue;
                }
                Boolean multiKey = probeMultiKey(db, table, name, firstField);
                if (multiKey != null) {
                    multiKeyByIndex.put(name, multiKey);
                }
            }
        }

        return assembleCatalog(safeOptions, isMongos, storageStats, building, indexSpecs, multiKeyByIndex);
    }

    static List<Map<Object, Object>> assembleCatalog(Document options, boolean isMongos, Document storageStats,
            Set<String> building, List<Document> indexSpecs, Map<String, Boolean> multiKeyByIndex) {
        if (options == null || storageStats == null || building == null || indexSpecs == null || indexSpecs.isEmpty()) {
            return List.of();
        }
        Object shardedObj = storageStats.get("sharded");
        boolean sharded = Boolean.TRUE.equals(shardedObj) || (isMongos && !Boolean.FALSE.equals(shardedObj));
        String shardFieldType = sharded ? "string" : "missing";

        List<Map<String, Object>> normalizedIndexes = new ArrayList<>(indexSpecs.size());
        for (Document spec : indexSpecs) {
            String name = spec.getString("name");
            boolean ready = name != null && !building.contains(name);
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("ready", ready);
            Boolean multiKey = name == null ? null : multiKeyByIndex.get(name);
            if (multiKey != null) {
                entry.put("multikey", multiKey);
            }
            entry.put("spec", toPlainMap(spec));
            normalizedIndexes.add(entry);
        }

        Map<String, Object> metadata = new LinkedHashMap<>();
        metadata.put("options", toPlainMap(options));
        metadata.put("indexes", normalizedIndexes);

        Map<Object, Object> row = new LinkedHashMap<>();
        row.put("metadata", metadata);
        row.put("shardFieldType", shardFieldType);
        return List.of(row);
    }

    private static Boolean probeMultiKey(MongoDatabase db, String table, String indexName, String firstField) {
        try {
            Document explain = db.runCommand(new Document("explain",
                    new Document("find", table)
                            .append("filter", new Document(firstField, new Document("$gte", new MinKey())))
                            .append("hint", indexName))
                    .append("verbosity", "queryPlanner"));
            return extractMultiKey(explain, indexName);
        } catch (RuntimeException failure) {
            return null;
        }
    }

    /**
     * Extracts {@code isMultiKey} from {@code explain(queryPlanner)} for the exact hinted index.
     * Returns {@code null} (fail-closed) when no matching index scan stage reports a boolean flag.
     */
    static Boolean extractMultiKey(Document explain, String indexName) {
        if (explain == null || indexName == null) {
            return null;
        }
        Document planner = explain.get("queryPlanner", Document.class);
        if (planner == null) {
            return null;
        }
        Document winningPlan = planner.get("winningPlan", Document.class);
        if (winningPlan == null) {
            return null;
        }
        List<Boolean> flags = new ArrayList<>();
        if (!collectMultiKeyFlags(winningPlan, indexName, flags, 0)) {
            return null;
        }
        if (flags.isEmpty()) {
            return null;
        }
        for (Boolean flag : flags) {
            if (Boolean.TRUE.equals(flag)) {
                return Boolean.TRUE;
            }
        }
        return Boolean.FALSE;
    }

    private static boolean collectMultiKeyFlags(Document node, String indexName, List<Boolean> flags, int depth) {
        if (node == null || depth > 32) {
            return false;
        }
        String stage = node.getString("stage");
        if (("IXSCAN".equals(stage) || "EXPRESS_IXSCAN".equals(stage))
                && indexName.equals(node.getString("indexName"))) {
            Object multiKey = node.get("isMultiKey");
            if (!(multiKey instanceof Boolean flag)) {
                return false;
            }
            flags.add(flag);
        }
        if (!visitChildPlan(node.get("queryPlan"), indexName, flags, depth + 1)) {
            return false;
        }
        if (!visitChildPlan(node.get("inputStage"), indexName, flags, depth + 1)) {
            return false;
        }
        if (!visitChildList(node.get("inputStages"), indexName, flags, depth + 1)) {
            return false;
        }
        Object shards = node.get("shards");
        if (shards instanceof List<?> shardList) {
            for (Object shard : shardList) {
                if (!(shard instanceof Document shardDoc)) {
                    return false;
                }
                Document shardPlan = shardDoc.get("winningPlan", Document.class);
                if (shardPlan == null || !collectMultiKeyFlags(shardPlan, indexName, flags, depth + 1)) {
                    return false;
                }
            }
        }
        return true;
    }

    private static boolean visitChildPlan(Object child, String indexName, List<Boolean> flags, int depth) {
        if (child == null) {
            return true;
        }
        if (!(child instanceof Document childDoc)) {
            return false;
        }
        return collectMultiKeyFlags(childDoc, indexName, flags, depth);
    }

    private static boolean visitChildList(Object children, String indexName, List<Boolean> flags, int depth) {
        if (children == null) {
            return true;
        }
        if (!(children instanceof List<?> list)) {
            return false;
        }
        for (Object item : list) {
            if (!(item instanceof Document childDoc) || !collectMultiKeyFlags(childDoc, indexName, flags, depth)) {
                return false;
            }
        }
        return true;
    }

    static ResolvedTarget resolveTarget(Map<String, Object> settings) {
        if (hasCustomTlsMaterial(settings)) {
            return null;
        }
        boolean uriMode = !Boolean.FALSE.equals(settings.get("isUri"));
        String configuredUri = stringValue(settings.get("uri"));
        String configuredDb = stringValue(settings.get("database"));
        boolean enableSsl = Boolean.TRUE.equals(settings.get("ssl"));
        String uri;
        if (uriMode && configuredUri != null) {
            uri = configuredUri;
        } else {
            String host = stringValue(settings.get("host"));
            if (host == null || configuredDb == null) {
                return null;
            }
            StringBuilder assembled = new StringBuilder("mongodb://");
            String user = stringValue(settings.get("user"));
            String password = rawNonEmptyString(settings.get("password"));
            if (user != null && password != null) {
                assembled.append(percentEncodeUserInfo(user))
                        .append(':')
                        .append(percentEncodeUserInfo(password))
                        .append('@');
            }
            assembled.append(host).append('/').append(configuredDb);
            String additional = stringValue(settings.get("additionalString"));
            if (additional != null) {
                assembled.append(additional.startsWith("?") ? additional : "?" + additional);
            }
            uri = assembled.toString();
        }
        try {
            ConnectionString connectionString = new ConnectionString(uri);
            String database = connectionString.getDatabase();
            if (database == null || database.isBlank()) {
                database = configuredDb;
            }
            if (database == null || database.isBlank()) {
                return null;
            }
            return new ResolvedTarget(connectionString, database, enableSsl);
        } catch (RuntimeException invalid) {
            return null;
        }
    }

    private static boolean hasCustomTlsMaterial(Map<String, Object> settings) {
        return stringValue(settings.get("sslCA")) != null
                || stringValue(settings.get("sslKey")) != null
                || stringValue(settings.get("sslPass")) != null;
    }

    private static String percentEncodeUserInfo(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
    }

    private static String rawNonEmptyString(Object value) {
        return value instanceof String text && !text.isEmpty() ? text : null;
    }

    private static String stringValue(Object value) {
        if (value instanceof String text) {
            String trimmed = text.trim();
            return trimmed.isEmpty() ? null : trimmed;
        }
        return null;
    }

    private static Set<String> extractBuildingIndexes(Document storageStats) {
        Object raw = storageStats.get("indexBuilds");
        if (raw == null) {
            return Set.of();
        }
        if (!(raw instanceof List<?> list)) {
            return null;
        }
        Set<String> building = new HashSet<>();
        for (Object item : list) {
            if (!(item instanceof String name)) {
                return null;
            }
            building.add(name);
        }
        return building;
    }

    private static boolean isIdentityOrUnique(Document spec) {
        return "_id_".equals(spec.getString("name")) || Boolean.TRUE.equals(spec.get("unique"));
    }

    private static boolean isExplainableUniqueSpec(Document spec) {
        if (Boolean.TRUE.equals(spec.get("prepareUnique"))
                || Boolean.TRUE.equals(spec.get("sparse"))
                || spec.containsKey("partialFilterExpression")
                || !isSimpleCollation(spec.get("collation"))) {
            return false;
        }
        Document key = spec.get("key", Document.class);
        if (key == null || key.isEmpty()) {
            return false;
        }
        for (var entry : key.entrySet()) {
            if (entry.getKey() == null || entry.getKey().isBlank() || entry.getKey().contains(".")) {
                return false;
            }
            if (!(entry.getValue() instanceof Number direction)
                    || (direction.doubleValue() != 1.0 && direction.doubleValue() != -1.0)) {
                return false;
            }
        }
        return true;
    }

    private static String firstKeyField(Document spec) {
        Document key = spec.get("key", Document.class);
        if (key == null || key.isEmpty()) {
            return null;
        }
        return key.keySet().iterator().next();
    }

    private static boolean isSimpleCollation(Object value) {
        if (value == null) {
            return true;
        }
        return value instanceof Map<?, ?> collation && "simple".equals(collation.get("locale"));
    }

    private static List<Document> drainCursor(MongoDatabase db, Document reply, String defaultCollection) {
        Document cursor = reply.get("cursor", Document.class);
        if (cursor == null) {
            return List.of();
        }
        List<Document> rows = new ArrayList<>();
        appendDocuments(cursor.get("firstBatch"), rows);
        long cursorId = cursorId(cursor);
        String collection = cursorCollection(cursor, defaultCollection);
        int rounds = 0;
        try {
            while (cursorId != 0L) {
                if (++rounds > MAX_CURSOR_ROUNDS) {
                    killCursorQuietly(db, collection, cursorId);
                    return List.of();
                }
                Document more = db.runCommand(new Document("getMore", cursorId).append("collection", collection));
                Document nextCursor = more.get("cursor", Document.class);
                if (nextCursor == null) {
                    killCursorQuietly(db, collection, cursorId);
                    return List.of();
                }
                appendDocuments(nextCursor.get("nextBatch"), rows);
                cursorId = cursorId(nextCursor);
            }
        } catch (RuntimeException failure) {
            killCursorQuietly(db, collection, cursorId);
            throw failure;
        }
        return rows;
    }

    private static void appendDocuments(Object batch, List<Document> out) {
        if (batch instanceof List<?> list) {
            for (Object item : list) {
                if (item instanceof Document doc) {
                    out.add(doc);
                }
            }
        }
    }

    private static long cursorId(Document cursor) {
        Object id = cursor.get("id");
        return id instanceof Number number ? number.longValue() : 0L;
    }

    private static String cursorCollection(Document cursor, String fallback) {
        String ns = cursor.getString("ns");
        if (ns != null) {
            int dot = ns.indexOf('.');
            if (dot >= 0 && dot + 1 < ns.length()) {
                return ns.substring(dot + 1);
            }
        }
        return fallback;
    }

    private static void killCursorQuietly(MongoDatabase db, String collection, long cursorId) {
        if (cursorId == 0L || collection == null || collection.isBlank()) {
            return;
        }
        try {
            db.runCommand(new Document("killCursors", collection).append("cursors", List.of(cursorId)));
        } catch (RuntimeException ignored) {
            // Best-effort server cursor cleanup.
        }
    }

    private static Map<String, Object> toPlainMap(Document doc) {
        Map<String, Object> map = new LinkedHashMap<>();
        for (var entry : doc.entrySet()) {
            map.put(entry.getKey(), toPlainValue(entry.getValue()));
        }
        return map;
    }

    private static Object toPlainValue(Object value) {
        if (value instanceof Document nested) {
            return toPlainMap(nested);
        }
        if (value instanceof Map<?, ?> map) {
            Map<Object, Object> copy = new LinkedHashMap<>();
            for (var entry : map.entrySet()) {
                copy.put(entry.getKey(), toPlainValue(entry.getValue()));
            }
            return copy;
        }
        if (value instanceof List<?> list) {
            List<Object> copy = new ArrayList<>(list.size());
            for (Object item : list) {
                copy.add(toPlainValue(item));
            }
            return copy;
        }
        return value;
    }
}
