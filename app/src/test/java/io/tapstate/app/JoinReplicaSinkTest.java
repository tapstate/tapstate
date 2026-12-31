package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import io.tapstate.adapters.mongostore.MongoJoinResultStore;
import io.tapstate.adapters.pdk.PdkSinkPort;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.sql.JoinPlan;
import io.tapstate.core.sql.JoinTree;
import io.tapstate.runtime.engine.join.MapJoinStores;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.SrsConsumerRun;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class JoinReplicaSinkTest {
    @Test void anAlreadySettledScanCanRepublishLostOuterBoundsWithoutRewritingFacts() throws Exception {
        exercise(true, false);
    }

    @Test void typedSourceKeysHaveSeparateContributions() throws Exception {
        exercise(false, false);
    }

    @Test void aRefusedConnectorLeavesTheApplicationUnconsumed() throws Exception {
        exercise(false, true);
    }

    @Test void missingRetainedEventPreventsEvenReplayOfAnInterruptedFact() throws Exception {
        exercise(true, false, true);
    }

    private static void exercise(boolean complete, boolean rejected) throws Exception {
        exercise(complete, rejected, false);
    }

    @Test void failedCoordinationClosesEachWriterOnceAndKeepsTheFirstFailure() throws Exception {
        exercise(false, false, false, true);
    }

    private static void exercise(boolean complete, boolean rejected, boolean missing) throws Exception {
        exercise(complete, rejected, missing, false);
    }

    private static void exercise(boolean complete, boolean rejected, boolean missing, boolean failCoordination) throws Exception {
        var scope = new PipelineIntentScope("cluster", 1, "cache", "shop", 1);
        var run = new SrsConsumerRun(scope, "chain", "src", 1, "member", "boot", 1, 1, 1);
        var binding = new PipelineCaptureBindings.LoggedSource(run, 1, Map.of("orders", -1L));
        var input = new JoinReplicaPreparation.Input(binding, "src", "", "", "orders", "orders");
        var member = mock(HazelcastInstance.class);
        var authorization = mock(ExecutionAuthorization.class);
        when(authorization.require(new ExecutionFence(scope, run.originalClaim()))).thenReturn(run.originalClaim());
        when(member.getUserContext()).thenReturn(new ConcurrentHashMap<>());
        member.getUserContext().put(ExecutionAuthorization.USER_CONTEXT_KEY, authorization);
        var plan = mock(JoinPlan.class);
        var fact = mock(JoinTree.Source.class);
        when(fact.name()).thenReturn("o");
        when(plan.factSource()).thenReturn(fact);
        var prepared = mock(JoinReplicaPreparation.class);
        var results = mock(MongoJoinResultStore.class);
        var checkpoint = new MongoJoinResultStore.Checkpoint(4, 2, missing ? "interrupted" : null, complete);
        when(prepared.results()).thenReturn(results);
        var dimension = new JoinReplicaPreparation.Input(binding, "src", "", "", "customers", "customers");
        var inputs = Map.of("o", input, "c", dimension);
        when(prepared.inputs()).thenReturn(inputs);
        when(prepared.matches()).thenReturn(mock(JoinReplicaMatches.class));
        when(results.beginEvent(any(), anyLong())).thenReturn(true);
        when(results.beginEvent(any(), anyLong(), eq(false))).thenReturn(true);
        when(prepared.pipeline()).thenReturn("shop");
        when(results.admit(any(), any(), any(), any())).thenReturn(checkpoint);
        when(results.checkpoint()).thenReturn(checkpoint);
        var load = mock(JoinReplicaFullLoad.class);
        when(load.fact(any(), any())).thenReturn(true);
        when(load.encodedFact(any(), any(), any(), any(), anyBoolean())).thenReturn(true);
        when(load.beginScan()).thenReturn(2L);
        when(prepared.openHandle(any(), any(), any(), any())).thenReturn(load);
        if (rejected) when(prepared.openHandle(any(), any(), any(), any())).thenThrow(ThreeLayerStorePort.refused());
        var sink = mock(PdkSinkWriterFactory.class);
        when(sink.config()).thenReturn(new io.tapstate.spi.sink.SinkConfig("fixture", Map.of(),
                io.tapstate.spi.sink.WriteMode.UPSERT, io.tapstate.spi.sink.DdlPolicy.FAIL));
        when(sink.targets()).thenReturn(Map.of("wide", new io.tapstate.spi.sink.TargetTable("orders", List.of())));
        var port = mock(PdkSinkPort.class);
        when(sink.joinPort(member)).thenReturn(port);
        if (rejected) when(port.openPreparedJoin(any(), any(), any())).thenThrow(ThreeLayerStorePort.refused());
        var proof = mock(MongoJoinResultStore.Submission.class);
        member.getUserContext().put(JoinReplicaSink.STORE, (JoinReplicaSink.Admission) (step, sql, admittedInputs, target, guard) ->
                Optional.of(new JoinReplicaPreparation.Authorized(prepared, proof, target)));
        var factory = new JoinReplicaSink("wide", plan, List.of("id"), inputs,
                (ignored, pipeline, step) -> new MapJoinStores(), sink, "actual-target");
        try (var local = mockStatic(PdkSinkWriterFactory.class)) {
            local.when(PdkSinkWriterFactory::localMember).thenReturn(member);
            if (failCoordination) {
                var first = mock(io.tapstate.adapters.pdk.PdkJoinWriter.class);
                var second = mock(io.tapstate.adapters.pdk.PdkJoinWriter.class);
                var failure = new IllegalStateException("coordination refused");
                var cleanup = new IllegalStateException("peer close failed");
                doThrow(failure).when(results).coordinate(anyList());
                doThrow(cleanup).when(second).close();
                var matches = prepared.matches();
                var otherStore = mock(MongoJoinResultStore.class);
                var primary = new JoinReplicaFullLoad("shop", matches, results, List.of(), first, Runnable::run, null);
                var peer = new JoinReplicaFullLoad("shop", matches, otherStore, List.of(), second, Runnable::run, null);
                when(prepared.openHandle(any(), any(), any(), any())).thenReturn(primary, peer);
                var outputs = List.of(factory.current().getFirst(), new JoinReplicaSink.Output(sink, "peer"));
                var multi = new JoinReplicaSink("wide", plan, List.of("id"), factory.inputs(), factory.stores(), outputs);
                try (var writer = multi.getEx()) {
                    org.assertj.core.api.Assertions.assertThatThrownBy(() -> writer.write(List.of()))
                            .isSameAs(failure).hasSuppressedException(cleanup);
                }
                verify(first).close();
                verify(second).close();
                return;
            }
            try (var writer = factory.getEx()) {
                var row = Envelope.read(0, "wide", Map.of("id", 42), null);
                if (rejected) {
                    org.assertj.core.api.Assertions.assertThatThrownBy(() -> writer.write(List.of(row)))
                            .isInstanceOf(io.tapstate.core.common.TapstateException.class);
                    verify(results, never()).admit(any(), any(), any(), any());
                    return;
                }
                if (missing) {
                    var outage = new io.tapstate.core.common.TapstateException(io.tapstate.spi.store.IoError.STORE_UNAVAILABLE,
                            Map.of("detail", "MongoTimeoutException"), null);
                    when(results.openEvent()).thenThrow(outage).thenReturn(Optional.of(new MongoJoinResultStore.Event("orders", 2, 0)));
                    var attempt = writer.write(List.of(row)).toCompletableFuture();
                    org.assertj.core.api.Assertions.assertThatThrownBy(attempt::join).cause().isSameAs(outage);
                    var stores = mock(io.tapstate.spi.store.SrsStores.class);
                    var log = mock(io.tapstate.spi.store.SrsLogStore.class);
                    when(prepared.stores()).thenReturn(stores);
                    when(stores.log()).thenReturn(log);
                    when(log.readBatch(anyString(), eq(0L), eq(1))).thenReturn(new io.tapstate.spi.store.SrsLogBatch(
                            new io.tapstate.spi.store.SrsLogBounds(0, 0), Map.of()));
                    var result = writer.write(List.of(row)).toCompletableFuture();
                    org.assertj.core.api.Assertions.assertThatThrownBy(result::join)
                            .cause().isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                                    failure -> assertThat(failure.code()).isEqualTo(io.tapstate.spi.store.IoError.SRS_CONSUMER_UNAVAILABLE));
                    verify(load, never()).beginScan();
                    verify(results, never()).finishEvent(any());
                    return;
                }
                if (!complete) {
                    writer.snapshotDelivered("customers");
                    var text = Envelope.read(0, "wide", Map.of("id", "42"), null);
                    var hex = "00112233445566778899aabb";
                    var objectId = new io.tapstate.core.event.ConvertedValue(hex, "OBJECT_ID");
                    writer.write(List.of(row, text, Envelope.read(0, "wide", Map.of("id", hex), null),
                            Envelope.read(0, "wide", Map.of("id", objectId), null))).toCompletableFuture().join();
                    var identities = org.mockito.ArgumentCaptor.forClass(String.class);
                    verify(load, times(4)).fact(identities.capture(), any());
                    assertThat(identities.getAllValues()).doesNotHaveDuplicates();
                    verify(load, never()).covered(anyLong());
                    writer.snapshotDelivered("orders");
                    verify(load).covered(2L);
                    writer.snapshotDelivered("wide");
                    verify(load).covered(2L);
                    return;
                }
                var result = writer.write(List.of(row)).toCompletableFuture().join();
                assertThat(result.written()).isZero();
                assertThat(result.acknowledgedRows()).isOne();
                writer.snapshotDelivered("orders");
                verify(results).admit(any(), any(), any(), any());
                verify(sink, never()).prepareTargets(any());
                verify(load, never()).fact(any(), any());
                var change = Envelope.update(9, "orders", Map.of(), Map.of("id", 42, "amount", 10), null)
                        .withOrder(new io.tapstate.core.event.SourceOrder(2, 0));
                var stores = mock(io.tapstate.spi.store.SrsStores.class);
                var log = mock(io.tapstate.spi.store.SrsLogStore.class);
                when(prepared.stores()).thenReturn(stores);
                when(stores.log()).thenReturn(log);
                when(stores.models()).thenReturn(mock(io.tapstate.spi.store.SrsModelStore.class));
                var record = new io.tapstate.spi.store.SrsLogRecord(null, change.op(), change.ts(), change.before(),
                        change.after(), 1, run.originalClaim(), 2);
                when(log.readBatch(anyString(), eq(0L), eq(1))).thenReturn(new io.tapstate.spi.store.SrsLogBatch(
                        new io.tapstate.spi.store.SrsLogBounds(0, -1), Map.of(0L, record)));
                var delivery = writer.write(List.of(change)).toCompletableFuture().join();
                assertThat(delivery.acknowledgedRows()).isOne();
                var ordered = inOrder(load, results);
                ordered.verify(load).encodedFact(anyString(), eq(change.after()), isNull(),
                        eq(io.tapstate.runtime.engine.join.JoinStateEncoding.encodeRow(change.after())), eq(true));
                ordered.verify(results).finishEvent(new MongoJoinResultStore.Event("orders", 2, 0));
            }
        }
    }
}
