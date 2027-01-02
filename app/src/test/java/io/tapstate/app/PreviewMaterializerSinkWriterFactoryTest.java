package io.tapstate.app;

import io.tapstate.control.core.DraftModelRefresh.PlannedOutput;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.dsl.NodeColumns;
import io.tapstate.core.dsl.NodeModelDerivation;
import io.tapstate.core.dsl.NodeModelEvidence;
import io.tapstate.spi.sink.TargetField;
import io.tapstate.spi.sink.TargetTable;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.runtime.probe.PipelinePreviewRequest.DraftModelSelection;
import io.tapstate.spi.store.DraftModelStore;
import io.tapstate.spi.store.PipelineDraft;
import io.tapstate.spi.store.PipelineDraftStore;
import io.tapstate.spi.store.StorePort;

import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.schema.value.TapNumberValue;
import io.tapdata.entity.schema.value.TapRawValue;
import io.tapstate.adapters.pdk.TapEventCodec;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.sink.WriteMode;
import io.tapstate.spi.sink.WriteResult;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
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
    void materializedNumericWrappersAreRestoredForTheTargetPreview() throws Exception {
        var name = mapName();
        var codecs = new TapCodecsRegistry();
        var big = java.math.BigInteger.TEN.pow(38);
        var source = TapInsertRecordEvent.create().table("orders").after(Map.of(
                "id", new TapRawValue((short) 25), "items", List.of(TapNumberValue.ofNumber(big))));
        var event = TapEventCodec.decodeSnapshotRow(source, codecs, Map.of());
        try (var writer = factory(name, Map.of("orders", List.of("id")), WriteMode.UPSERT).getEx()) {
            writer.write(List.of(event, event)).toCompletableFuture().join();
        }
        Map<String, String> stored = member.getMap(name);
        assertThat(stored).containsOnlyKeys("orders:[25]");
        var image = PreviewDocumentStorage.decode(stored.get("orders:[25]"));
        assertThat(image).isEqualTo(event.after());
        var result = (TapInsertRecordEvent) TapEventCodec.encode(Envelope.read(1, "orders", image, null), codecs);
        assertThat(result.getAfter()).containsEntry("id", (short) 25)
                .containsEntry("items", List.of(new java.math.BigDecimal(big)));
    }

    @Test
    void previewReadbackPreservesSourceClocksAndLeavesSimilarTextUntouched() throws Exception {
        String name = mapName();
        var codecs = new TapCodecsRegistry();
        var local = java.time.LocalDateTime.parse("2026-11-01T01:30:12.123456789");
        var clocks = List.of(local, local.toLocalTime(), local.toLocalDate(),
                java.time.OffsetTime.parse("01:30:12.123456789+05:45"), local.toString());
        var source = TapInsertRecordEvent.create().table("orders").after(Map.of(
                "values", clocks, "raw", new TapRawValue(clocks)));
        var event = TapEventCodec.decodeChange(source, codecs, Map.of());
        try (var writer = factory(name, Map.of(), WriteMode.APPEND).getEx()) {
            writer.write(List.of(event)).toCompletableFuture().join();
        }
        var document = member.<String, String>getMap(name).values().iterator().next();
        var image = PreviewDocumentStorage.decode(document);
        assertThat(image).isEqualTo(event.after());
        var output = (TapInsertRecordEvent) TapEventCodec.encode(Envelope.read(1L, "orders", image, null), codecs);
        assertThat(output.getAfter()).containsEntry("values", clocks).containsEntry("raw", clocks);
    }

    @Test
    void aMatchKeyEditChangesMaterializationAndKeepsTheSamePerTableSnapshots() throws Exception {
        var source = Mockito.mock(StoreBackedDagSource.class);
        var store = Mockito.mock(StorePort.class);
        var drafts = Mockito.mock(PipelineDraftStore.class);
        var snapshots = Mockito.mock(DraftModelStore.class);
        var draft = Mockito.mock(PipelineDraft.class);
        Mockito.when(store.drafts()).thenReturn(drafts);
        Mockito.when(store.draftModels()).thenReturn(snapshots);
        Mockito.when(drafts.get("flow")).thenReturn(Optional.of(draft));
        Mockito.when(draft.revision()).thenReturn(1L);
        var plans = new ArrayList<PlannedOutput>();
        var saved = new LinkedHashMap<String, DraftModelStore.Snapshot>();
        for (String stream : List.of("orders", "returns")) {
            String table = "archive_" + stream;
            var output = new DraftModelStore.Output("target", table, stream);
            var plan = new PlannedOutput(output, "a".repeat(64), null,
                    () -> { throw new AssertionError("the saved model should be reused"); });
            plans.add(plan);
            var columns = NodeColumns.known(Map.of("id", "INT64 NOT NULL", "tenant", "STRING NOT NULL", "number", "INT64 NOT NULL"));
            var input = new NodeModelDerivation.SourceNode(stream, "input", "input", stream, stream, columns);
            var businessKey = stream.equals("orders") ? List.of("tenant", "number") : List.of("number");
            var evidence = NodeModelEvidence.source(input, List.of(
                    new NodeModelEvidence.SourceIdentity(NodeModelEvidence.Kind.PRIMARY_KEY, List.of("id"), true),
                    new NodeModelEvidence.SourceIdentity(NodeModelEvidence.Kind.UNIQUE_INDEX, businessKey, true, true)));
            var target = new TargetTable(table, List.of(new TargetField("id", "BIGINT", true)));
            saved.put(plan.modelId(), new DraftModelStore.Snapshot(plan.modelId(), "target", stream, table,
                    plan.inputFingerprint(), 1, DraftModelInputs.render(target, evidence, "a".repeat(64), List.of(stream))));
        }
        Mockito.when(snapshots.get("flow", saved.keySet())).thenReturn(saved);
        Mockito.when(source.draftModelOutputs(Mockito.eq("target"), Mockito.any(), Mockito.isNull(), Mockito.isNull(), Mockito.eq(true)))
                .thenReturn(plans);
        String prefix = """
                version: tapstate/v1
                kind: pipeline
                id: flow
                source: input
                serve:
                  from: input
                  sync:
                    - id: target
                      source: sink
                      rename: { prefix: archive_ }
                """;
        var parser = new DslParser();
        var request = new DraftModelSelection("target", 1);
        var primary = DraftPreviewModels.capture(store, source, null, (PipelineResource) parser.parse(prefix),
                "target", request, () -> {});
        String overrides = "      match_fields_by_table: { archive_orders: [tenant, number] }";
        var config = (PipelineResource) parser.parse(prefix + "      match_fields: [number]\n" + overrides);
        var selected = DraftPreviewModels.capture(store, source, null, config, "target", request, () -> {});
        assertThat(selected.identities()).isEqualTo(primary.identities());
        assertThat(primary.keys()).containsEntry("orders", List.of("id")).containsEntry("returns", List.of("id"));
        var onlyOrders = DraftPreviewModels.capture(store, source, null,
                (PipelineResource) parser.parse(prefix + overrides), "target", request, () -> {});
        assertThat(onlyOrders.keys()).containsEntry("orders", List.of("tenant", "number")).containsEntry("returns", List.of("id"));

        String map = mapName();
        try (var writer = factory(map, selected.keys(), WriteMode.UPSERT).getEx()) {
            var row = Map.<String, Object>of("tenant", "A", "id", 7, "number", 42);
            writer.write(List.of(Envelope.insert(1, "orders", row, null), Envelope.insert(2, "returns", row, null)))
                    .toCompletableFuture().join();
            assertThat(member.<String, String>getMap(map).keySet()).containsExactlyInAnyOrder("orders:[\"A\",42]", "returns:[42]");
        }
        var badFields = (PipelineResource) parser.parse(prefix + overrides.replace("tenant", "missing"));
        assertThatThrownBy(() -> DraftPreviewModels.capture(store, source, null, badFields, "target", request, () -> {}))
                .hasMessageContaining("missing").hasMessageContaining("archive_orders");
        var badTable = (PipelineResource) parser.parse(prefix + overrides.replace("archive_orders", "orders"));
        assertThatThrownBy(() -> DraftPreviewModels.capture(store, source, null, badTable, "target", request, () -> {}))
                .hasMessageContaining("orders").hasMessageContaining("target");
        for (String nonUnique : List.of("[number]", "[number, tenant]")) {
            var relaxed = (PipelineResource) parser.parse(prefix + overrides.replace("[tenant, number]", nonUnique));
            var captured = DraftPreviewModels.capture(store, source, null, relaxed, "target", request, () -> {});
            assertThat(captured.keys()).containsEntry("returns", List.of("id"));
        }
        Mockito.verify(snapshots, Mockito.times(7)).get("flow", saved.keySet());

        // Two streams landing on the same physical table remain allowed as non-unique match keys.
        var second = new PlannedOutput(new DraftModelStore.Output("target", "archive_orders", "other"),
                "b".repeat(64), null, () -> { throw new AssertionError("unexpected derivation"); });
        var first = plans.getFirst();
        var orders = saved.get(first.modelId());
        var other = new DraftModelStore.Snapshot(second.modelId(), "target", "other", "archive_orders",
                second.inputFingerprint(), 1, orders.modelJson());
        var merged = Map.of(first.modelId(), orders, second.modelId(), other);
        Mockito.when(snapshots.get("flow", merged.keySet())).thenReturn(merged);
        Mockito.when(source.draftModelOutputs(Mockito.eq("target"), Mockito.any(), Mockito.isNull(), Mockito.isNull(), Mockito.eq(false)))
                .thenReturn(List.of(first, second));
        var original = (PipelineResource) parser.parse(prefix + "view: {id: parallel, from: input, primary_key: id}\n");
        var multiStream = DraftPreviewModels.capture(store, source, null, config, "target", request, () -> {}, original);
        assertThat(multiStream.keys())
                .containsEntry("orders", List.of("tenant", "number"))
                .containsEntry("other", List.of("tenant", "number"));
        Mockito.verify(snapshots).get("flow", merged.keySet());
        Mockito.verifyNoMoreInteractions(snapshots);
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
