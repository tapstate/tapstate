package io.tapstate.app;

import io.tapstate.core.dsl.NodeColumns;

import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.sink.WriteMode;
import io.tapstate.spi.sink.WriteResult;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletionException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PreviewMaterializerSinkWriterFactoryTest {

    private static HazelcastInstance member;

    @BeforeAll
    static void startMember() {
        Config config = new Config();
        config.setClusterName("preview-materializer-test-" + UUID.randomUUID());
        config.getNetworkConfig().getJoin().getMulticastConfig().setEnabled(false);
        config.getNetworkConfig().getJoin().getTcpIpConfig().setEnabled(false);
        config.getNetworkConfig().setPort(0).setPortAutoIncrement(false);
        member = Hazelcast.newHazelcastInstance(config);
    }

    @AfterAll
    static void stopMember() {
        member.shutdown();
    }

    @Test
    void appendsPayloadsFromRowsAndDoesNotRequireKeys() throws Exception {
        String mapName = mapName();
        SinkWriter writer = factory(mapName, Map.of(), WriteMode.APPEND).getEx();

        WriteResult result = writer.write(List.of(
                Envelope.insert(1L, "orders", Map.of("id", 1, "name", "first"), null),
                Envelope.update(2L, "orders", Map.of("id", 1), Map.of("id", 1, "name", "second"), null),
                Envelope.delete(3L, "orders", Map.of("id", 1, "name", "deleted"), null),
                Envelope.ddl(4L, "orders", Map.of("table", "orders")),
                new Envelope(Op.UPDATE, 5L, "orders", null, null, null)))
                .toCompletableFuture().join();

        Map<String, String> rows = member.getMap(mapName);
        assertThat(result).isEqualTo(new WriteResult(3, 4));
        assertThat(rows.keySet()).containsExactlyInAnyOrder("append:00000000000000000000", "append:00000000000000000001",
                "append:00000000000000000002");
        assertThat(PreviewDocumentStorage.decode(rows.get("append:00000000000000000002")))
                .containsEntry("id", 1L).containsEntry("name", "deleted");
        writer.close();
        assertThatThrownBy(() -> writer.write(List.of()).toCompletableFuture().join())
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(IllegalStateException.class);
    }

    @Test
    void upsertsMergeRemovedFieldsAndHandleChangedAndDeletedKeys() {
        String mapName = mapName();
        SinkWriter writer = factory(mapName, Map.of("orders", List.of("tenant", "id")), WriteMode.UPSERT).getEx();
        Map<String, String> rows = member.getMap(mapName);

        writer.write(List.of(Envelope.insert(1L, "orders",
                Map.of("tenant", "a", "id", 1, "name", "first", "obsolete", true), null)))
                .toCompletableFuture().join();
        writer.write(List.of(Envelope.update(2L, "orders",
                Map.of("tenant", "a", "id", 1), Map.of("tenant", "a", "id", 1, "name", "updated"), null)
                .withRemoved(Set.of("obsolete"))))
                .toCompletableFuture().join();

        Map<String, Object> updated = PreviewDocumentStorage.decode(rows.values().iterator().next());
        assertThat(updated).containsEntry("name", "updated").doesNotContainKey("obsolete");

        writer.write(List.of(Envelope.update(3L, "orders", Map.of("tenant", "a", "id", 1),
                Map.of("tenant", "a", "id", 2, "name", "moved"), null))).toCompletableFuture().join();
        assertThat(rows).hasSize(1);
        assertThat(PreviewDocumentStorage.decode(rows.values().iterator().next()))
                .containsEntry("id", 2L).containsEntry("name", "moved");

        writer.write(List.of(Envelope.delete(4L, "orders", Map.of("tenant", "a", "id", 2), null)))
                .toCompletableFuture().join();
        assertThat(rows).isEmpty();
        writer.close();
    }

    @Test
    void upsertPreviewAcknowledgesAnAbsentAfterImageWithoutMaterializingIt() {
        String mapName = mapName();
        try (SinkWriter writer = factory(mapName, Map.of("orders", List.of("id")), WriteMode.UPSERT).getEx()) {
            var receipt = writer.write(List.of(Envelope.update(1L, "orders", Map.of("id", 1), null, null)))
                    .toCompletableFuture().join();
            assertThat(receipt).isEqualTo(new WriteResult(0, 1));
            assertThat((Map<?, ?>) member.getMap(mapName)).isEmpty();
        }
    }

    @Test
    void rejectsUnresolvedAndMissingOutputIdentityWithCodedFailures() {
        String mapName = mapName();
        SinkWriter writer = factory(mapName, Map.of("orders", List.of("id")), WriteMode.UPSERT).getEx();

        assertThatThrownBy(() -> writer.write(List.of(Envelope.insert(1L, "unknown", Map.of("id", 1), null)))
                .toCompletableFuture().join())
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(io.tapstate.core.common.TapstateException.class);
        assertThatThrownBy(() -> writer.write(List.of(Envelope.insert(2L, "orders", Map.of("name", "missing"), null)))
                .toCompletableFuture().join())
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(io.tapstate.core.common.TapstateException.class);
        writer.close();
    }

    @Test
    void upsertsNullKeyValuesWhenTheStreamAllowsNullableGroupKeys() {
        String mapName = mapName();
        SinkWriter writer = new PreviewMaterializerSinkWriterFactory(
                mapName, Map.of("by_region", List.of("region")), WriteMode.UPSERT, Set.of("by_region")).getEx();
        Map<String, Object> nullRegionFirst = new java.util.LinkedHashMap<>();
        nullRegionFirst.put("region", null);
        nullRegionFirst.put("order_count", 1L);
        Map<String, Object> nullRegionUpdated = new java.util.LinkedHashMap<>();
        nullRegionUpdated.put("region", null);
        nullRegionUpdated.put("order_count", 2L);

        writer.write(List.of(
                Envelope.insert(1L, "by_region", nullRegionFirst, null),
                Envelope.insert(2L, "by_region", nullRegionUpdated, null),
                Envelope.insert(3L, "by_region", Map.of("region", "EU", "order_count", 4L), null)))
                .toCompletableFuture().join();

        Map<String, String> rows = member.getMap(mapName);
        assertThat(rows).hasSize(2);
        assertThat(PreviewDocumentStorage.decode(rows.get("by_region:[null]")))
                .containsEntry("region", null)
                .containsEntry("order_count", 2L);
        assertThat(PreviewDocumentStorage.decode(rows.get("by_region:[\"EU\"]")))
                .containsEntry("region", "EU")
                .containsEntry("order_count", 4L);
        writer.close();
    }

    @Test
    void aggregateStreamReplacesPriorFailureMarkersOnRecoveryWhileNonAggregateStreamMergesPartialUpdates() {
        String mapName = mapName();
        try (SinkWriter writer = new PreviewMaterializerSinkWriterFactory(
                mapName,
                Map.of("by_region", List.of("region"), "orders", List.of("id")),
                WriteMode.UPSERT,
                Set.of("by_region")).getEx()) {
            writer.write(List.of(
                    Envelope.insert(1L, "by_region", Map.of(
                            "region", "EU",
                            "order_count", 1L,
                            "__tap", Map.of("aggregate", Map.of("code", "TS0500008"))), null),
                    Envelope.insert(2L, "by_region", Map.of(
                            "region", "EU",
                            "order_count", 2L), null),
                    Envelope.insert(3L, "orders", Map.of(
                            "id", 10L,
                            "region", "EU",
                            "status", "open"), null),
                    Envelope.update(4L, "orders", null, Map.of(
                            "id", 10L,
                            "status", "paid"), null)))
                    .toCompletableFuture().join();
        }

        Map<String, String> rows = member.getMap(mapName);
        assertThat(PreviewDocumentStorage.decode(rows.get("by_region:[\"EU\"]")))
                .containsOnly(Map.entry("region", "EU"), Map.entry("order_count", 2L));
        assertThat(PreviewDocumentStorage.decode(rows.get("orders:[10]")))
                .containsEntry("id", 10L)
                .containsEntry("region", "EU")
                .containsEntry("status", "paid");
    }

    @Test
    void aCompositeKeyOverwriteRefusesUpsertInsteadOfCollapsingDistinctRows() {
        var source = new io.tapstate.spi.sink.TargetTable("orders", List.of(
                new io.tapstate.spi.sink.TargetField("id", "INT", true),
                new io.tapstate.spi.sink.TargetField("tenant", "INT", true)));
        var columns = NodeColumns.known(Map.of("id", "INT64 NOT NULL", "tenant", "INT64 NOT NULL"));
        var input = List.of(
                Envelope.insert(1L, "orders", Map.of("id", 1L, "tenant", 10L), null),
                Envelope.insert(2L, "orders", Map.of("id", 1L, "tenant", 20L), null));
        String controlMap = mapName();
        try (SinkWriter writer = factory(controlMap, Map.of("orders", List.of("id", "tenant")), WriteMode.UPSERT).getEx()) {
            assertThat(writer.write(input).toCompletableFuture().join().written()).isEqualTo(2);
            assertThat((Map<?, ?>) member.getMap(controlMap)).hasSize(2);
        }

        var projection = new io.tapstate.core.model.TransformBody.MapProjection(
                Map.of("tenant", io.tapstate.core.model.FieldRule.computed("after.tenant + 1")));
        var transform = io.tapstate.adapters.transform.StatelessTransforms.map(
                io.tapstate.adapters.transform.MapSpec.from(projection));
        var output = input.stream().flatMap(row -> transform.transform(row).stream()).toList();
        assertThat(output).extracting(Envelope::after).containsExactly(
                Map.of("id", 1L, "tenant", 11L), Map.of("id", 1L, "tenant", 21L));
        var produced = NodeColumns.of(projection, Map.of("in", columns), null);
        var published = StoreBackedDagSource.publishedAs(source, produced, columns);
        var keys = published.fields().stream().filter(io.tapstate.spi.sink.TargetField::primaryKey)
                .map(io.tapstate.spi.sink.TargetField::name).toList();
        String resultMap = mapName();
        try (SinkWriter writer = factory(resultMap, Map.of("orders", keys), WriteMode.UPSERT).getEx()) {
            var writeFuture = writer.write(output).toCompletableFuture();
            assertThatThrownBy(writeFuture::join)
                    .isInstanceOf(CompletionException.class)
                    .hasCauseInstanceOf(io.tapstate.core.common.TapstateException.class)
                    .hasRootCauseMessage("TS0360001 {reason=the output identity for stream 'orders' is unresolved}");
            assertThat((Map<?, ?>) member.getMap(resultMap)).isEmpty();
        }
    }

    private static PreviewMaterializerSinkWriterFactory factory(
            String mapName, Map<String, List<String>> keys, WriteMode mode) {
        return new PreviewMaterializerSinkWriterFactory(mapName, keys, mode);
    }

    private static String mapName() {
        return "preview-materializer-" + UUID.randomUUID();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> parse(String json) {
        return (Map<String, Object>) JsonReader.parse(json);
    }
}
