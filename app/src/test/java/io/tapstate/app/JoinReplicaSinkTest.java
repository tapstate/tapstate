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

    private static void exercise(boolean complete, boolean rejected) throws Exception {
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
        var checkpoint = new MongoJoinResultStore.Checkpoint(4, 2, null, complete);
        when(prepared.results()).thenReturn(results);
        when(prepared.pipeline()).thenReturn("shop");
        when(results.admit(any(), any(), any(), any())).thenReturn(checkpoint);
        when(results.checkpoint()).thenReturn(checkpoint);
        var load = mock(JoinReplicaFullLoad.class);
        when(load.fact(any(), any())).thenReturn(true);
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
        member.getUserContext().put(JoinReplicaSink.STORE, (JoinReplicaSink.Admission) (step, sql, inputs, target, guard) ->
                Optional.of(new JoinReplicaPreparation.Authorized(prepared, proof, target)));
        var factory = new JoinReplicaSink("wide", plan, List.of("id"), Map.of("o", input),
                (ignored, pipeline, step) -> new MapJoinStores(), sink, "actual-target");
        try (var local = mockStatic(PdkSinkWriterFactory.class)) {
            local.when(PdkSinkWriterFactory::localMember).thenReturn(member);
            try (var writer = factory.getEx()) {
                var row = Envelope.read(0, "wide", Map.of("id", 42), null);
                if (rejected) {
                    org.assertj.core.api.Assertions.assertThatThrownBy(() -> writer.write(List.of(row)))
                            .isInstanceOf(io.tapstate.core.common.TapstateException.class);
                    verify(results, never()).admit(any(), any(), any(), any());
                    return;
                }
                if (!complete) {
                    var text = Envelope.read(0, "wide", Map.of("id", "42"), null);
                    var hex = "00112233445566778899aabb";
                    var objectId = new io.tapstate.core.event.ConvertedValue(hex, "OBJECT_ID");
                    writer.write(List.of(row, text, Envelope.read(0, "wide", Map.of("id", hex), null),
                            Envelope.read(0, "wide", Map.of("id", objectId), null))).toCompletableFuture().join();
                    var identities = org.mockito.ArgumentCaptor.forClass(String.class);
                    verify(load, times(4)).fact(identities.capture(), any());
                    assertThat(identities.getAllValues()).doesNotHaveDuplicates();
                    return;
                }
                var result = writer.write(List.of(row)).toCompletableFuture().join();
                assertThat(result.written()).isZero();
                assertThat(result.acknowledgedRows()).isOne();
                writer.snapshotDelivered("orders");
                verify(results).admit(any(), any(), any(), any());
                verify(sink, never()).prepareTargets(any());
                verify(load, never()).fact(any(), any());
            }
        }
    }
}
