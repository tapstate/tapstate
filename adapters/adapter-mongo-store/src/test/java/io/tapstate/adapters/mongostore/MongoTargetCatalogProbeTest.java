package io.tapstate.adapters.mongostore;

import com.mongodb.client.MongoDatabase;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class MongoTargetCatalogProbeTest {

    @Test
    void resolvesUriAndStandardSettingsAndRefusesCustomTlsOrMissingDatabase() {
        var uriResolved = MongoTargetCatalogProbe.resolveTarget(Map.of(
                "isUri", true,
                "uri", "mongodb://user:pass@localhost:27017/orders_db?retryWrites=true"));
        assertThat(uriResolved).isNotNull();
        assertThat(uriResolved.database()).isEqualTo("orders_db");
        assertThat(uriResolved.enableSsl()).isFalse();

        var uriFallbackDb = MongoTargetCatalogProbe.resolveTarget(Map.of(
                "isUri", true,
                "uri", "mongodb://localhost:27017/",
                "database", "fallback_db"));
        assertThat(uriFallbackDb).isNotNull();
        assertThat(uriFallbackDb.database()).isEqualTo("fallback_db");

        var stdResolved = MongoTargetCatalogProbe.resolveTarget(Map.of(
                "isUri", false,
                "host", "localhost:27017",
                "database", "sales",
                "user", "app@user",
                "password", "p@ss:1",
                "additionalString", "authSource=admin",
                "ssl", true));
        assertThat(stdResolved).isNotNull();
        assertThat(stdResolved.database()).isEqualTo("sales");
        assertThat(stdResolved.enableSsl()).isTrue();

        var spacedCredentials = MongoTargetCatalogProbe.resolveTarget(Map.of(
                "isUri", false,
                "host", "localhost:27017",
                "database", "sales",
                "user", "app user+1@host%2",
                "password", " p@ss word+1:%2/3*4~5 ",
                "additionalString", "authSource=admin"));
        assertThat(spacedCredentials).isNotNull();
        assertThat(spacedCredentials.connectionString().getCredential()).isNotNull();
        assertThat(spacedCredentials.connectionString().getCredential().getUserName()).isEqualTo("app user+1@host%2");
        assertThat(new String(spacedCredentials.connectionString().getCredential().getPassword()))
                .isEqualTo(" p@ss word+1:%2/3*4~5 ");

        var stdNoAuth = MongoTargetCatalogProbe.resolveTarget(Map.of(
                "isUri", false,
                "host", "localhost:27017",
                "database", "sales",
                "additionalString", "?retryWrites=true"));
        assertThat(stdNoAuth).isNotNull();
        assertThat(stdNoAuth.database()).isEqualTo("sales");

        assertThat(MongoTargetCatalogProbe.resolveTarget(Map.of("isUri", true, "uri", "mongodb://localhost:27017/")))
                .isNull();
        assertThat(MongoTargetCatalogProbe.resolveTarget(Map.of("isUri", true, "uri", "not-a-uri")))
                .isNull();
        assertThat(MongoTargetCatalogProbe.resolveTarget(Map.of("isUri", false, "database", "sales")))
                .isNull();
        assertThat(MongoTargetCatalogProbe.resolveTarget(Map.of(
                "isUri", true,
                "uri", "mongodb://localhost:27017/orders_db",
                "sslCA", "-----BEGIN CERTIFICATE-----"))).isNull();
        assertThat(MongoTargetCatalogProbe.resolveTarget(Map.of(
                "isUri", true,
                "uri", "mongodb://localhost:27017/orders_db",
                "sslKey", "key"))).isNull();
        assertThat(MongoTargetCatalogProbe.resolveTarget(Map.of(
                "isUri", true,
                "uri", "mongodb://localhost:27017/orders_db",
                "sslPass", "secret"))).isNull();

        assertThat(MongoTargetCatalogProbe.read(null, "orders")).isEmpty();
        assertThat(MongoTargetCatalogProbe.read(Map.of(), " ")).isEmpty();
        assertThat(MongoTargetCatalogProbe.read(Map.of(), "system.indexes")).isEmpty();
        assertThat(MongoTargetCatalogProbe.read(Map.of("isUri", true, "uri", "not-a-uri"), "orders")).isEmpty();
    }

    @Test
    void extractsMultiKeyAcrossClassicSbeAndShardedPlansAndFailsClosedWhenMissing() {
        assertThat(MongoTargetCatalogProbe.extractMultiKey(null, "uq")).isNull();
        assertThat(MongoTargetCatalogProbe.extractMultiKey(new Document(), "uq")).isNull();
        assertThat(MongoTargetCatalogProbe.extractMultiKey(new Document("queryPlanner", new Document()), "uq")).isNull();

        Document classicScalar = new Document("queryPlanner", new Document("winningPlan",
                new Document("stage", "FETCH").append("inputStage",
                        new Document("stage", "IXSCAN")
                                .append("indexName", "uq_tenant_order")
                                .append("isMultiKey", false))));
        assertThat(MongoTargetCatalogProbe.extractMultiKey(classicScalar, "uq_tenant_order")).isFalse();

        Document sbeMultiKey = new Document("queryPlanner", new Document("winningPlan",
                new Document("queryPlan", new Document("stage", "FETCH").append("inputStage",
                        new Document("stage", "EXPRESS_IXSCAN")
                                .append("indexName", "uq_tags")
                                .append("isMultiKey", true)))));
        assertThat(MongoTargetCatalogProbe.extractMultiKey(sbeMultiKey, "uq_tags")).isTrue();

        Document multiInputStages = new Document("queryPlanner", new Document("winningPlan",
                new Document("stage", "OR").append("inputStages", List.of(
                        new Document("stage", "IXSCAN").append("indexName", "uq_key").append("isMultiKey", false)))));
        assertThat(MongoTargetCatalogProbe.extractMultiKey(multiInputStages, "uq_key")).isFalse();

        Document shardedMixed = new Document("queryPlanner", new Document("winningPlan",
                new Document("stage", "SHARD_MERGE").append("shards", List.of(
                        new Document("winningPlan", new Document("stage", "IXSCAN")
                                .append("indexName", "uq_key").append("isMultiKey", false)),
                        new Document("winningPlan", new Document("stage", "IXSCAN")
                                .append("indexName", "uq_key").append("isMultiKey", true))))));
        assertThat(MongoTargetCatalogProbe.extractMultiKey(shardedMixed, "uq_key")).isTrue();

        Document missingFlag = new Document("queryPlanner", new Document("winningPlan",
                new Document("stage", "IXSCAN").append("indexName", "uq_key")));
        assertThat(MongoTargetCatalogProbe.extractMultiKey(missingFlag, "uq_key")).isNull();

        Document badChildren = new Document("queryPlanner", new Document("winningPlan",
                new Document("stage", "FETCH").append("inputStage", "not-a-document")));
        assertThat(MongoTargetCatalogProbe.extractMultiKey(badChildren, "uq_key")).isNull();

        Document badInputStages = new Document("queryPlanner", new Document("winningPlan",
                new Document("stage", "OR").append("inputStages", List.of("bad"))));
        assertThat(MongoTargetCatalogProbe.extractMultiKey(badInputStages, "uq_key")).isNull();

        Document badShards = new Document("queryPlanner", new Document("winningPlan",
                new Document("stage", "SHARD_MERGE").append("shards", List.of(new Document()))));
        assertThat(MongoTargetCatalogProbe.extractMultiKey(badShards, "uq_key")).isNull();

        Document collScan = new Document("queryPlanner", new Document("winningPlan",
                new Document("stage", "COLLSCAN")));
        assertThat(MongoTargetCatalogProbe.extractMultiKey(collScan, "uq_key")).isNull();

        Document wrongIndex = new Document("queryPlanner", new Document("winningPlan",
                new Document("stage", "IXSCAN").append("indexName", "other_idx").append("isMultiKey", false)));
        assertThat(MongoTargetCatalogProbe.extractMultiKey(wrongIndex, "uq_key")).isNull();
    }

    @Test
    void assemblesNormalizedCatalogPreservingShardingBuildingAndIndexMetadata() {
        assertThat(MongoTargetCatalogProbe.assembleCatalog(null, false, new Document(), Set.of(), List.of(), Map.of()))
                .isEmpty();
        Document idSpec = new Document("v", 2).append("key", new Document("_id", 1)).append("name", "_id_");
        Document uniqueSpec = new Document("v", 2)
                .append("key", new Document("tenant", 1).append("order_no", 1))
                .append("name", "uq_tenant_order")
                .append("unique", true);
        Document buildingSpec = new Document("v", 2)
                .append("key", new Document("email", 1))
                .append("name", "uq_email")
                .append("unique", true);

        var unsharded = MongoTargetCatalogProbe.assembleCatalog(
                new Document("collation", new Document("locale", "simple")), false, new Document(), Set.of("uq_email"),
                List.of(idSpec, uniqueSpec, buildingSpec),
                Map.of("_id_", false, "uq_tenant_order", false));
        assertThat(unsharded).hasSize(1);
        assertThat(unsharded.getFirst()).containsEntry("shardFieldType", "missing");
        @SuppressWarnings("unchecked")
        var metadata = (Map<String, Object>) unsharded.getFirst().get("metadata");
        @SuppressWarnings("unchecked")
        var indexes = (List<Map<String, Object>>) metadata.get("indexes");
        assertThat(indexes).hasSize(3);
        assertThat(indexes.get(0)).containsEntry("ready", true).containsEntry("multikey", false);
        assertThat(indexes.get(1)).containsEntry("ready", true).containsEntry("multikey", false);
        assertThat(indexes.get(2)).containsEntry("ready", false);
        assertThat(indexes.get(2).containsKey("multikey")).isFalse();

        var shardedOnMongos = MongoTargetCatalogProbe.assembleCatalog(
                new Document(), true, new Document("sharded", true), Set.of(),
                List.of(idSpec, uniqueSpec), Map.of("_id_", false, "uq_tenant_order", false));
        assertThat(shardedOnMongos.getFirst()).containsEntry("shardFieldType", "string");

        var unknownOnMongos = MongoTargetCatalogProbe.assembleCatalog(
                new Document(), true, new Document(), Set.of(),
                List.of(idSpec, uniqueSpec), Map.of("_id_", false, "uq_tenant_order", false));
        assertThat(unknownOnMongos.getFirst()).containsEntry("shardFieldType", "string");

        var unshardedOnMongos = MongoTargetCatalogProbe.assembleCatalog(
                new Document(), true, new Document("sharded", false), Set.of(),
                List.of(idSpec, uniqueSpec), Map.of("_id_", false, "uq_tenant_order", false));
        assertThat(unshardedOnMongos.getFirst()).containsEntry("shardFieldType", "missing");
    }

    @Test
    void readsNormalizedCatalogFromDatabaseIncludingMultiBatchIndexesAndSkippedSpecs() {
        MongoDatabase db = mock(MongoDatabase.class);
        Document idSpec = new Document("v", 2).append("key", new Document("_id", 1)).append("name", "_id_");
        Document uniqueSpec = new Document("v", 2)
                .append("key", new Document("tenant", 1).append("order_no", -1))
                .append("name", "uq_tenant_order")
                .append("unique", true);
        Document nonUniqueSpec = new Document("v", 2)
                .append("key", new Document("status", 1))
                .append("name", "idx_status");
        Document sparseSpec = new Document("v", 2)
                .append("key", new Document("code", 1))
                .append("name", "uq_sparse")
                .append("unique", true)
                .append("sparse", true);
        Document partialSpec = new Document("v", 2)
                .append("key", new Document("ref", 1))
                .append("name", "uq_partial")
                .append("unique", true)
                .append("partialFilterExpression", new Document("active", true));
        Document dottedSpec = new Document("v", 2)
                .append("key", new Document("nested.id", 1))
                .append("name", "uq_dotted")
                .append("unique", true);
        Document hashedSpec = new Document("v", 2)
                .append("key", new Document("hash_col", "hashed"))
                .append("name", "uq_hashed")
                .append("unique", true);
        Document buildingSpec = new Document("v", 2)
                .append("key", new Document("email", 1))
                .append("name", "uq_building")
                .append("unique", true);
        Document failingExplainSpec = new Document("v", 2)
                .append("key", new Document("hidden_k", 1))
                .append("name", "uq_hidden")
                .append("unique", true);

        when(db.runCommand(any(Bson.class))).thenAnswer(inv -> {
            Document cmd = (Document) inv.getArgument(0);
            if (cmd.containsKey("listCollections")) {
                return cursorReply("app.$cmd.listCollections", 0L, List.of(
                        new Document("name", "orders").append("type", "collection")
                                .append("options", new Document("tags", List.of("a", Map.of("k", "v"))))));
            }
            if (cmd.containsKey("hello")) {
                return new Document("isWritablePrimary", true);
            }
            if (cmd.containsKey("aggregate")) {
                return cursorReply("app.orders", 0L, List.of(
                        new Document("storageStats", new Document("sharded", false)
                                .append("indexBuilds", List.of("uq_building")))));
            }
            if (cmd.containsKey("listIndexes")) {
                return cursorReply("app.orders", 77L, List.of(idSpec, uniqueSpec, nonUniqueSpec, sparseSpec));
            }
            if (cmd.containsKey("getMore")) {
                return new Document("cursor", new Document("id", 0L).append("ns", "app.orders")
                        .append("nextBatch", List.of(partialSpec, dottedSpec, hashedSpec, buildingSpec, failingExplainSpec)));
            }
            if (cmd.containsKey("explain")) {
                Document find = cmd.get("explain", Document.class);
                String hint = find.getString("hint");
                if ("uq_hidden".equals(hint)) {
                    throw new IllegalStateException("hidden index cannot be hinted");
                }
                return new Document("queryPlanner", new Document("winningPlan",
                        new Document("stage", "FETCH").append("inputStage",
                                new Document("stage", "IXSCAN")
                                        .append("indexName", hint)
                                        .append("isMultiKey", false))));
            }
            throw new AssertionError("unexpected command: " + cmd.keySet());
        });

        var rows = MongoTargetCatalogProbe.readFromDatabase(db, "orders");
        assertThat(rows).hasSize(1);
        assertThat(rows.getFirst()).containsEntry("shardFieldType", "missing");
        @SuppressWarnings("unchecked")
        var metadata = (Map<String, Object>) rows.getFirst().get("metadata");
        @SuppressWarnings("unchecked")
        var indexes = (List<Map<String, Object>>) metadata.get("indexes");
        assertThat(indexes).hasSize(9);
        assertThat(indexes.get(0)).containsEntry("ready", true).containsEntry("multikey", false);
        assertThat(indexes.get(1)).containsEntry("ready", true).containsEntry("multikey", false);
        assertThat(indexes.get(2).containsKey("multikey")).isFalse();
        assertThat(indexes.get(3).containsKey("multikey")).isFalse();
        assertThat(indexes.get(7)).containsEntry("ready", false);
        assertThat(indexes.get(8).containsKey("multikey")).isFalse();
    }

    @Test
    void readFromDatabaseFailsClosedForViewsMissingCollectionsMalformedStatsAndCursorErrors() {
        // Missing collection
        MongoDatabase missingDb = mock(MongoDatabase.class);
        when(missingDb.runCommand(any(Bson.class))).thenReturn(cursorReply("app.$cmd.listCollections", 0L, List.of()));
        assertThat(MongoTargetCatalogProbe.readFromDatabase(missingDb, "orders")).isEmpty();

        // View instead of collection
        MongoDatabase viewDb = mock(MongoDatabase.class);
        when(viewDb.runCommand(any(Bson.class))).thenReturn(cursorReply("app.$cmd.listCollections", 0L,
                List.of(new Document("name", "orders").append("type", "view"))));
        assertThat(MongoTargetCatalogProbe.readFromDatabase(viewDb, "orders")).isEmpty();

        // Malformed indexBuilds in storageStats
        MongoDatabase badBuildsDb = mock(MongoDatabase.class);
        when(badBuildsDb.runCommand(any(Bson.class))).thenAnswer(inv -> {
            Document cmd = (Document) inv.getArgument(0);
            if (cmd.containsKey("listCollections")) {
                return cursorReply("app.$cmd.listCollections", 0L,
                        List.of(new Document("name", "orders").append("type", "collection")));
            }
            if (cmd.containsKey("hello")) return new Document("isWritablePrimary", true);
            return cursorReply("app.orders", 0L, List.of(
                    new Document("storageStats", new Document("indexBuilds", List.of(123)))));
        });
        assertThat(MongoTargetCatalogProbe.readFromDatabase(badBuildsDb, "orders")).isEmpty();

        // Non-simple collection collation skips explain and preserves collation for rejection
        MongoDatabase collatedDb = mock(MongoDatabase.class);
        when(collatedDb.runCommand(any(Bson.class))).thenAnswer(inv -> {
            Document cmd = (Document) inv.getArgument(0);
            if (cmd.containsKey("listCollections")) {
                return cursorReply("app.$cmd.listCollections", 0L, List.of(
                        new Document("name", "orders").append("type", "collection")
                                .append("options", new Document("collation", new Document("locale", "en")))));
            }
            if (cmd.containsKey("hello")) return new Document("isWritablePrimary", true);
            if (cmd.containsKey("aggregate")) {
                return cursorReply("app.orders", 0L, List.of(new Document("storageStats", new Document())));
            }
            if (cmd.containsKey("listIndexes")) {
                return cursorReply("app.orders", 0L, List.of(
                        new Document("v", 2).append("key", new Document("_id", 1)).append("name", "_id_")));
            }
            throw new AssertionError("explain must not run for non-simple collection collation: " + cmd.keySet());
        });
        var collated = MongoTargetCatalogProbe.readFromDatabase(collatedDb, "orders");
        assertThat(collated).hasSize(1);

        // Cursor getMore failure triggers killCursors cleanup
        MongoDatabase cursorFailDb = mock(MongoDatabase.class);
        AtomicBoolean killed = new AtomicBoolean();
        when(cursorFailDb.runCommand(any(Bson.class))).thenAnswer(inv -> {
            Document cmd = (Document) inv.getArgument(0);
            if (cmd.containsKey("listCollections")) return cursorReply("app.$cmd.listCollections", 99L, List.of());
            if (cmd.containsKey("getMore")) throw new IllegalStateException("cursor broken");
            if (cmd.containsKey("killCursors")) {
                killed.set(true);
                return new Document("ok", 1);
            }
            return new Document();
        });
        assertThatThrownBy(() -> MongoTargetCatalogProbe.readFromDatabase(cursorFailDb, "orders"))
                .hasMessage("cursor broken");
        assertThat(killed.get()).isTrue();

        // Cursor exceeding round cap triggers killCursors and fails closed
        MongoDatabase runawayDb = mock(MongoDatabase.class);
        AtomicInteger moreCount = new AtomicInteger();
        AtomicBoolean runawayKilled = new AtomicBoolean();
        when(runawayDb.runCommand(any(Bson.class))).thenAnswer(inv -> {
            Document cmd = (Document) inv.getArgument(0);
            if (cmd.containsKey("listCollections")) return cursorReply("app.$cmd.listCollections", 55L, List.of());
            if (cmd.containsKey("getMore")) {
                moreCount.incrementAndGet();
                return new Document("cursor", new Document("id", 55L).append("ns", "app.orders").append("nextBatch", List.of()));
            }
            if (cmd.containsKey("killCursors")) {
                runawayKilled.set(true);
                return new Document("ok", 1);
            }
            return new Document();
        });
        assertThat(MongoTargetCatalogProbe.readFromDatabase(runawayDb, "orders")).isEmpty();
        assertThat(moreCount.get()).isEqualTo(64);
        assertThat(runawayKilled.get()).isTrue();
    }

    private static Document cursorReply(String ns, long cursorId, List<Document> batch) {
        return new Document("cursor", new Document("id", cursorId).append("ns", ns).append("firstBatch", batch));
    }
}
