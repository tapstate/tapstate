package io.tapstate.app;

import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.SourceOrder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.SourceMode;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.TableRef;
import io.tapstate.core.model.ViewBlock;
import io.tapstate.spi.store.DiscoveredSourceModel;
import io.tapstate.spi.store.ConsumerOffset;
import io.tapstate.spi.store.ConsumerProgressKind;
import io.tapstate.spi.store.SrsConsumerId;
import io.tapstate.spi.store.SourceModel;
import io.tapstate.spi.store.SourceTable;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * The read-side counterpart of the sink-ack writer: given a pipeline id, it resolves each table the
 * pipeline's sources read to the durable source position that pipeline's sink has acked, keyed by table. It
 * keys off the same source -> table -> mining-chain resolution the writer advances under, so the position a
 * sink advanced is the position this reads back. A table whose sink has not acked yet, a chain with no
 * consumer record for the pipeline, and a pipeline no longer stored all resolve to no entry -- an absent
 * position reads as "not acked yet", never as a sentinel.
 */
class StoreBackedSinkPositionsTest {

    private static final String PIPELINE = "orders-pipe";

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"sync: [{source: dest}]", "use: shared", "filtered", "view"})
    void aDottedCaptureCannotOverwriteAQualifiedSourcePosition(String writer) {
        var artifacts = new InMemoryArtifactStore();
        var store = new InMemoryStorePort(artifacts);
        for (String id : List.of("src", "other", "third")) {
            var source = source(id, id.equals("third") ? "src.orders" : "orders", id);
            artifacts.save(source);
            seedAck(store, source, id + "-position");
        }
        artifacts.save(new SourceResource("fourth", null, "fake", Map.of("host", "fourth"),
                SourceMode.CDC, null, null, null));
        artifacts.save(new io.tapstate.core.dsl.DslParser().parse("""
                version: tapstate/v1
                kind: serve
                id: shared
                sync: [{source: dest, rename: {replace: {from: old_, to: ''}}}]
                """));
        artifacts.save(new io.tapstate.core.dsl.DslParser().parse(
                "version: tapstate/v1\nkind: view\nid: shared_view\nprimary_key: id\n"));
        for (String order : List.of("third, src, other", "src, other, third")) {
            for (String extra : List.of("", ", '/^fourth[.]items$/'", ", '/^items$/'")) {
                artifacts.save(new io.tapstate.core.dsl.DslParser().parse("""
                        version: tapstate/v1
                        kind: pipeline
                        id: orders-pipe
                        source: [%s%s]
                        %s
                        """.formatted(order, extra.contains("fourth") ? ", fourth" : "", writer.equals("view")
                                ? "view: {id: v, use: shared_view, from: src.orders}\nserve: {from: [v, other.orders" + extra
                                        + "], sync: [{source: dest, rename: {replace: {from: old_, to: ''}}}]}"
                                : writer.equals("filtered")
                                ? "transforms: [{id: f, type: filter, expr: 'true', from: [src.orders, other.orders" + extra + "]}]\nserve: {from: f, use: shared}"
                                : "serve: {from: [src.orders, other.orders" + extra + "], " + writer + "}")));
                assertThat(new StoreBackedSinkPositions(store).apply(PIPELINE)).containsOnly(
                        entry("src.orders", "src-position"), entry("other.orders", "other-position"),
                        entry("third.src.orders", "third-position"));
            }
        }
    }

    @Test
    void tablesOnOneSharedPhysicalSourceReadTheirOwnNodesConfirmedProgress() {
        InMemoryArtifactStore artifacts = new InMemoryArtifactStore();
        SourceResource cases = source("cases_src", "support_case", "crm");
        SourceResource mail = source("mail_src", "emailmessage", "crm");
        artifacts.save(cases);
        artifacts.save(mail);
        artifacts.save(pipeline(PIPELINE, cases.id(), mail.id()));
        InMemoryStorePort store = new InMemoryStorePort(artifacts);
        String chain = chainOf(cases);
        assertThat(chainOf(mail)).isEqualTo(chain);
        store.meta().create(chain, null);
        store.meta().upsertConsumerOffset(chain, new ConsumerOffset(
                SrsConsumerId.of(PIPELINE, cases.id()).value(), Map.of("support_case", 2L), null,
                List.of(), null, 0L, Map.of("support_case", new ChainPosition(new SourceOrder(1, 1), "low")),
                ConsumerProgressKind.SRS));
        store.meta().upsertConsumerOffset(chain, new ConsumerOffset(
                SrsConsumerId.of(PIPELINE, mail.id()).value(), Map.of("emailmessage", 1_000L), null,
                List.of(), null, 0L,
                Map.of("emailmessage", new ChainPosition(new SourceOrder(1, 1_000), "mail-after-high")),
                ConsumerProgressKind.SRS));

        assertThat(new StoreBackedSinkPositions(store).apply(PIPELINE))
                .containsOnly(entry("support_case", "low"), entry("emailmessage", "mail-after-high"));
    }

    @Test
    void qualifiesSameTableProgressEvenBeforeBothNodesHaveAcknowledged() {
        InMemoryArtifactStore artifacts = new InMemoryArtifactStore();
        SourceResource source = source("orders_src", "orders", "shop");
        artifacts.save(source);
        artifacts.save(new PipelineResource(PIPELINE, null, List.of(
                SourceRef.of(source.id(), true, Map.of(), "left"),
                SourceRef.of(source.id(), true, Map.of(), "right")),
                List.of(io.tapstate.core.model.Step.inline("both",
                        io.tapstate.core.model.FromClause.list(FromRef.literal("left.orders"), FromRef.literal("right.orders")),
                        new io.tapstate.core.model.TransformBody.Union(), null)),
                new ViewBlock.Inline("order_state", FromRef.literal("both"), "id", null), null, null, null));
        InMemoryStorePort store = new InMemoryStorePort(artifacts);
        String chain = chainOf(source);
        store.meta().create(chain, null);
        var reader = new StoreBackedSinkPositions(store);

        store.meta().upsertConsumerOffset(chain, aliasedOffset("left", "left-position"));
        assertThat(reader.apply(PIPELINE)).containsExactly(entry("left.orders", "left-position"));

        store.meta().upsertConsumerOffset(chain, aliasedOffset("right", "right-position"));
        assertThat(reader.apply(PIPELINE)).containsOnly(
                entry("left.orders", "left-position"), entry("right.orders", "right-position"));
    }

    private static ConsumerOffset aliasedOffset(String binding, String token) {
        return new ConsumerOffset(SrsConsumerId.of(PIPELINE, binding).value(), Map.of("orders", 1L), null,
                List.of(), null, 0L, Map.of("orders", new ChainPosition(new SourceOrder(1, 1), token)),
                ConsumerProgressKind.SRS);
    }

    @Test
    void anOldMultiTablePositionIsNotProjectedToAnUnconfirmedTable() {
        InMemoryArtifactStore artifacts = new InMemoryArtifactStore();
        SourceResource source = new SourceResource("crm_src", null, "fake", Map.of("host", "crm"),
                SourceMode.CDC, List.of(TableRef.literal("support_case"), TableRef.literal("emailmessage")),
                null, null);
        artifacts.save(source);
        artifacts.save(pipeline(PIPELINE, source.id()));
        InMemoryStorePort store = new InMemoryStorePort(artifacts);
        String chain = chainOf(source);
        store.meta().create(chain, null);
        store.meta().upsertConsumerOffset(chain, new ConsumerOffset(PIPELINE,
                Map.of("support_case", 2L, "emailmessage", 1_000L),
                new ChainPosition(new SourceOrder(1, 1_000), "mail-after-high")));

        assertThat(new StoreBackedSinkPositions(store).apply(PIPELINE)).isEmpty();
    }

    @Test
    void keysTheSinkAckedPositionByTheTableItsSourceReads() {
        InMemoryArtifactStore artifacts = new InMemoryArtifactStore();
        SourceResource source = source("orders_src", "orders", "h-orders");
        artifacts.save(source);
        artifacts.save(pipeline(PIPELINE, "orders_src"));
        InMemoryStorePort store = new InMemoryStorePort(artifacts);
        String chain = chainOf(source);
        store.meta().create(chain, null);
        store.meta().advanceSinkAcked(chain, PIPELINE, new ChainPosition(new SourceOrder(1, 6), "w6"));

        assertThat(new StoreBackedSinkPositions(store).apply(PIPELINE))
                .containsExactly(entry("orders", "w6"));
    }

    @Test
    void omitsThePositionOfAnUnreferencedTableOnTheSameSource() {
        InMemoryArtifactStore artifacts = new InMemoryArtifactStore();
        SourceResource source = new SourceResource("orders_src", null, "fake", Map.of("host", "h-orders"),
                SourceMode.CDC, List.of(TableRef.literal("orders"), TableRef.literal("customers")), null, null);
        artifacts.save(source);
        artifacts.save(new PipelineResource(PIPELINE, null, List.of(SourceRef.bare("orders_src")),
                null, new ViewBlock.Inline("order_state", FromRef.literal("orders"), "id", null),
                null, null, null));
        InMemoryStorePort store = new InMemoryStorePort(artifacts);
        String chain = chainOf(source);
        store.meta().create(chain, null);
        store.meta().advanceSinkAcked(chain, PIPELINE, new ChainPosition(new SourceOrder(1, 6), "w6"));

        assertThat(new StoreBackedSinkPositions(store).apply(PIPELINE))
                .containsExactly(entry("orders", "w6"));
    }

    @Test
    void resolvesADistinctPositionPerTableAcrossThePipelinesSources() {
        InMemoryArtifactStore artifacts = new InMemoryArtifactStore();
        SourceResource ordersSrc = source("orders_src", "orders", "h-orders");
        SourceResource itemsSrc = source("items_src", "items", "h-items");
        artifacts.save(ordersSrc);
        artifacts.save(itemsSrc);
        artifacts.save(pipeline(PIPELINE, "orders_src", "items_src"));
        InMemoryStorePort store = new InMemoryStorePort(artifacts);
        seedAck(store, ordersSrc, "w3");
        seedAck(store, itemsSrc, "w5");

        assertThat(new StoreBackedSinkPositions(store).apply(PIPELINE))
                .containsOnly(entry("orders", "w3"), entry("items", "w5"));
    }

    @Test
    void omitsATableWhoseSinkHasNotAckedYet() {
        InMemoryArtifactStore artifacts = new InMemoryArtifactStore();
        SourceResource source = source("orders_src", "orders", "h-orders");
        artifacts.save(source);
        artifacts.save(pipeline(PIPELINE, "orders_src"));
        InMemoryStorePort store = new InMemoryStorePort(artifacts);
        String chain = chainOf(source);
        store.meta().create(chain, null);
        // A read cursor exists, but the sink has not acked a source position yet: sinkAckedSrcpos stays null.
        store.meta().advanceConsumerReadSeq(chain, PIPELINE, "orders", 7L);

        assertThat(new StoreBackedSinkPositions(store).apply(PIPELINE)).isEmpty();
    }

    @Test
    void resolvesOnlyThisPipelinesAckWhenAnotherConsumerSharesTheChain() {
        // Two pipelines reading the same source share one mining chain, so its record carries both consumers'
        // offsets; the position projected must be this pipeline's, not whichever consumer sorts first.
        InMemoryArtifactStore artifacts = new InMemoryArtifactStore();
        SourceResource source = source("orders_src", "orders", "h-orders");
        artifacts.save(source);
        artifacts.save(pipeline(PIPELINE, "orders_src"));
        InMemoryStorePort store = new InMemoryStorePort(artifacts);
        String chain = chainOf(source);
        store.meta().create(chain, null);
        store.meta().advanceSinkAcked(chain, "other-pipe", new ChainPosition(new SourceOrder(1, 9), "w9"));
        store.meta().advanceSinkAcked(chain, PIPELINE, new ChainPosition(new SourceOrder(1, 6), "w6"));

        assertThat(new StoreBackedSinkPositions(store).apply(PIPELINE))
                .containsExactly(entry("orders", "w6"));
    }

    @Test
    void omitsAnotherConsumersAckWhenThisPipelineHasNotAckedOnTheSharedChain() {
        // Only a foreign consumer on the shared chain has acked; this pipeline has no position of its own yet.
        InMemoryArtifactStore artifacts = new InMemoryArtifactStore();
        SourceResource source = source("orders_src", "orders", "h-orders");
        artifacts.save(source);
        artifacts.save(pipeline(PIPELINE, "orders_src"));
        InMemoryStorePort store = new InMemoryStorePort(artifacts);
        String chain = chainOf(source);
        store.meta().create(chain, null);
        store.meta().advanceSinkAcked(chain, "other-pipe", new ChainPosition(new SourceOrder(1, 9), "w9"));

        assertThat(new StoreBackedSinkPositions(store).apply(PIPELINE)).isEmpty();
    }

    @Test
    void omitsAChainWithNoConsumerRecordForThePipeline() {
        InMemoryArtifactStore artifacts = new InMemoryArtifactStore();
        SourceResource source = source("orders_src", "orders", "h-orders");
        artifacts.save(source);
        artifacts.save(pipeline(PIPELINE, "orders_src"));
        InMemoryStorePort store = new InMemoryStorePort(artifacts);
        store.meta().create(chainOf(source), null); // seeded, but no consumer offset for this pipeline

        assertThat(new StoreBackedSinkPositions(store).apply(PIPELINE)).isEmpty();
    }

    @Test
    void isEmptyForAPipelineNoLongerStored() {
        assertThat(new StoreBackedSinkPositions(new InMemoryStorePort()).apply("gone")).isEmpty();
    }

    @Test
    void isEmptyWhileAnOmittedSelectionWaitsForDiscovery() {
        InMemoryArtifactStore artifacts = new InMemoryArtifactStore();
        SourceResource source = new SourceResource("orders_src", null, "fake", Map.of("host", "h-orders"),
                SourceMode.CDC, null, null, null);
        artifacts.save(source);
        artifacts.save(pipeline(PIPELINE, "orders_src"));

        assertThat(new StoreBackedSinkPositions(new InMemoryStorePort(artifacts)).apply(PIPELINE)).isEmpty();
    }

    @Test
    void propagates_invalid_selection_after_discovery() {
        InMemoryArtifactStore artifacts = new InMemoryArtifactStore();
        SourceResource source = new SourceResource("orders_src", null, "fake", Map.of("host", "h-orders"),
                SourceMode.CDC, List.of(TableRef.regex("[")), null, null);
        artifacts.save(source);
        artifacts.save(pipeline(PIPELINE, "orders_src"));
        InMemoryStorePort store = new InMemoryStorePort(artifacts);
        store.schemas().save(discovered("orders_src", "fake", new SourceTable(
                "orders", List.of(), List.of(), List.of())));

        assertThatThrownBy(() -> new StoreBackedSinkPositions(store).apply(PIPELINE))
                .isInstanceOf(TapstateException.class)
                .extracting(error -> ((TapstateException) error).code())
                .isEqualTo(ActuationError.SOURCE_TABLE_REGEX_INVALID);
    }

    private static void seedAck(InMemoryStorePort store, SourceResource source, String srcpos) {
        String chain = chainOf(source);
        store.meta().create(chain, null);
        store.meta().advanceSinkAcked(chain, PIPELINE, new ChainPosition(new SourceOrder(1, 1), srcpos));
    }

    private static String chainOf(SourceResource source) {
        return SourceCaptureResolution.of(source).chainId().value();
    }

    private static SourceResource source(String id, String table, String host) {
        return new SourceResource(id, null, "fake", Map.of("host", host), SourceMode.CDC,
                List.of(TableRef.literal(table)), null, null);
    }

    private static PipelineResource pipeline(String id, String... sourceIds) {
        return new PipelineResource(id, null,
                java.util.Arrays.stream(sourceIds).<SourceRef>map(SourceRef::bare).toList(),
                null, null, null, null, null);
    }

    private static DiscoveredSourceModel discovered(String connectionId, String connectorId, SourceTable table) {
        return new DiscoveredSourceModel(connectionId, connectorId, 0L, new SourceModel(List.of(table)));
    }
}
