package io.tapstate.adapters.mongostore;

import org.bson.Document;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class MongoTargetCatalogProbeTest {

    @Test
    void resolvesUriAndStandardSettingsAndRefusesCustomTlsOrMissingDatabase() {
        var uriResolved = MongoTargetCatalogProbe.resolveTarget(Map.of(
                "isUri", true,
                "uri", "mongodb://user:pass@localhost:27017/orders_db?retryWrites=true"));
        assertThat(uriResolved).isNotNull();
        assertThat(uriResolved.database()).isEqualTo("orders_db");
        assertThat(uriResolved.enableSsl()).isFalse();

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

        assertThat(MongoTargetCatalogProbe.resolveTarget(Map.of("isUri", true, "uri", "mongodb://localhost:27017/")))
                .isNull();
        assertThat(MongoTargetCatalogProbe.resolveTarget(Map.of(
                "isUri", true,
                "uri", "mongodb://localhost:27017/orders_db",
                "sslCA", "-----BEGIN CERTIFICATE-----"))).isNull();
    }

    @Test
    void extractsMultiKeyAcrossClassicSbeAndShardedPlansAndFailsClosedWhenMissing() {
        Document classicScalar = new Document("queryPlanner", new Document("winningPlan",
                new Document("stage", "FETCH").append("inputStage",
                        new Document("stage", "IXSCAN")
                                .append("indexName", "uq_tenant_order")
                                .append("isMultiKey", false))));
        assertThat(MongoTargetCatalogProbe.extractMultiKey(classicScalar, "uq_tenant_order")).isFalse();

        Document sbeMultiKey = new Document("queryPlanner", new Document("winningPlan",
                new Document("queryPlan", new Document("stage", "FETCH").append("inputStage",
                        new Document("stage", "IXSCAN")
                                .append("indexName", "uq_tags")
                                .append("isMultiKey", true)))));
        assertThat(MongoTargetCatalogProbe.extractMultiKey(sbeMultiKey, "uq_tags")).isTrue();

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

        Document collScan = new Document("queryPlanner", new Document("winningPlan",
                new Document("stage", "COLLSCAN")));
        assertThat(MongoTargetCatalogProbe.extractMultiKey(collScan, "uq_key")).isNull();

        Document wrongIndex = new Document("queryPlanner", new Document("winningPlan",
                new Document("stage", "IXSCAN").append("indexName", "other_idx").append("isMultiKey", false)));
        assertThat(MongoTargetCatalogProbe.extractMultiKey(wrongIndex, "uq_key")).isNull();
    }

    @Test
    void assemblesNormalizedCatalogPreservingShardingBuildingAndIndexMetadata() {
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
                new Document(), false, new Document(), Set.of("uq_email"),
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
        assertThat(shardedOnMongos.getFirst()).containsEntry("shardFieldType", "object");

        var unknownOnMongos = MongoTargetCatalogProbe.assembleCatalog(
                new Document(), true, new Document(), Set.of(),
                List.of(idSpec, uniqueSpec), Map.of("_id_", false, "uq_tenant_order", false));
        assertThat(unknownOnMongos.getFirst()).containsEntry("shardFieldType", "object");

        var unshardedOnMongos = MongoTargetCatalogProbe.assembleCatalog(
                new Document(), true, new Document("sharded", false), Set.of(),
                List.of(idSpec, uniqueSpec), Map.of("_id_", false, "uq_tenant_order", false));
        assertThat(unshardedOnMongos.getFirst()).containsEntry("shardFieldType", "missing");
    }
}
