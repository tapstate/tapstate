package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.*;
import io.tapstate.adapters.mongostore.MongoNestFullLoadStore;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.SourceOrder;
import static org.mockito.Mockito.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;

class PipelineCaptureBindingsTest {
    private static final PipelineIntentScope SCOPE=new PipelineIntentScope("cluster",1,"cache","flow",7);
    private static final WorkloadClaimFence CLAIM=new WorkloadClaimFence(new WorkloadClaimKey("cluster",WorkloadClaimType.PIPELINE_ACTUATION,"flow"),new WorkloadOwner("node","boot"),3,8,2);
    private static final ExecutionFence ORIGINAL=new ExecutionFence(SCOPE,CLAIM);
    private static PipelineCaptureBindings.SnapshotOnlySource bounded(long epoch) { return new PipelineCaptureBindings.SnapshotOnlySource("same-chain",Set.of("orders"),epoch); }
    @Test void aPreparedSnapshotRefusesAnUncoveredDeclaredBranchBeforeOpeningAReader() {
        var root = mock(io.tapstate.runtime.engine.nest.NestVertex.class);
        when(root.name()).thenReturn("root");
        var branch = mock(io.tapstate.runtime.engine.nest.NestTopology.Branch.class);
        var member = mock(com.hazelcast.core.HazelcastInstance.class);
        var ordinary = new ScopedNestReplicaLookups(Map.of());
        assertThat(ordinary.snapshotWidth("root")).isZero();
        assertThat(ordinary.bindSnapshot(member, root)).isNull();
        var missing = new ScopedNestReplicaLookups(Map.of(), Map.of("root", List.of()), null,
                Map.of("root", List.of(branch)), Map.of("root", 1));
        assertThat(missing.snapshotWidth("root")).isEqualTo(1);
        assertThatThrownBy(() -> missing.bindSnapshot(member, root)).isInstanceOf(NoSuchElementException.class);
        verifyNoInteractions(member);
    }

    @Test void distinctSourceNodesOnTheSamePhysicalChainHaveSeparateOriginalHandoffs() {
        var bindings=new PipelineCaptureBindings(ORIGINAL,Map.of(),Map.of(),Map.of("left",bounded(11),"right",bounded(11)),true);
        assertThat(bindings.bufferKey("left")).isNotEqualTo(bindings.bufferKey("right"));
        assertThat(bindings.requireSnapshot("left","same-chain","orders").epoch()).isEqualTo(11);
        assertThatThrownBy(() -> bindings.bufferKey("foreign")).isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> bindings.requireSnapshot("left","other-chain","orders")).isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> bindings.requireSnapshot("left","same-chain","other-table")).isInstanceOf(TapstateException.class);
    }
    @Test void aLoggedBindingKeepsCanonicalAndPhysicalCoordinatesSeparateWithoutWeakeningOriginalGuards() {
        var context=new SrsConsumerContext(new SrsConsumerKey("physical-chain","flow","left"),7);
        var member=new SrsConsumerMembership(context,1,false,Set.of("orders"),CLAIM);
        var run=SrsConsumerRun.of(SCOPE,member);
        var old=new PipelineCaptureBindings.LoggedSource(run,11,Map.of("orders",-1L));
        assertThat(old.canonicalChainId()).isEqualTo("physical-chain");
        var replacement=new PipelineCaptureBindings.LoggedSource(run,11,Map.of("orders",13L),"canonical-chain");
        var bindings=new PipelineCaptureBindings(ORIGINAL,Map.of("left",replacement),false);
        assertThat(bindings.require("left","physical-chain","orders")).isEqualTo(replacement);
        assertThatThrownBy(() -> bindings.require("left","canonical-chain","orders")).isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> bindings.require("right","physical-chain","orders")).isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> bindings.require("left","physical-chain","other-table")).isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> new PipelineCaptureBindings(ORIGINAL,Map.of("right",replacement),false)).isInstanceOf(TapstateException.class);
        var otherScope=new PipelineIntentScope("cluster",1,"cache","flow",8);
        var otherMember=new SrsConsumerMembership(new SrsConsumerContext(context.key(),8),1,false,Set.of("orders"),CLAIM);
        var other=new PipelineCaptureBindings.LoggedSource(SrsConsumerRun.of(otherScope,otherMember),11,Map.of("orders",13L),"canonical-chain");
        assertThatThrownBy(() -> new PipelineCaptureBindings(ORIGINAL,Map.of("left",other),false)).isInstanceOf(TapstateException.class);
    }

    private static ScopedNestLoad delivery() {
        var context = new SrsConsumerContext(new SrsConsumerKey("physical-chain", "flow", "left"), 7);
        var member = new SrsConsumerMembership(context, 1, false, Set.of("orders", "items"), CLAIM);
        return new ScopedNestLoad(SrsConsumerRun.of(SCOPE, member), "doc", "root", "orders", "view", "id");
    }

    @Test void deliveryRequiresAnExecutionFence() {
        com.hazelcast.function.SupplierEx<io.tapstate.spi.sink.SinkWriter> raw = () -> { throw new AssertionError(); };
        assertThat(FencedSinkWriterFactory.heldTo(raw, null)).isSameAs(raw);
        assertThatThrownBy(() -> FencedSinkWriterFactory.heldTo(raw, null, delivery()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test void onlySnapshotDocumentsRegisterAndConfirmDelivery() {
        var store = mock(MongoNestFullLoadStore.class);
        var load = delivery().new Bound(store, () -> {});
        var snapshot = new ChainPosition(SourceOrder.snapshotRow(1), null);
        var change = new ChainPosition(new SourceOrder(1, 3), "cdc");
        var rows = List.of(
                Envelope.insert(1, "doc", Map.of("id", 1), null).withPositions(Map.of("orders", snapshot)),
                Envelope.insert(2, "doc", Map.of("id", 2), null).withPositions(Map.of("orders", snapshot, "items", change)),
                Envelope.insert(3, "doc", Map.of("id", 3), null).withPositions(Map.of("orders", change, "items", snapshot)));
        assertThat(rows).extracting(load::covers).containsExactly(true, false, false);
        when(store.register(eq("view"), eq("id"), anyList())).thenReturn(1L);
        var state = load.protect(rows);
        var target = load.dispatch(rows);
        org.mockito.ArgumentCaptor<List<String>> registered = org.mockito.ArgumentCaptor.captor();
        verify(store).register(eq("view"), eq("id"), registered.capture());
        assertThat(registered.getValue()).hasSize(1);
        verify(store).dispatch("view", "id", registered.getValue());
        state.run();
        target.run();
        verify(store).stateConfirmed(1L);
        verify(store).targetConfirmed("view", "id", registered.getValue());
    }

    @Test void tokenOnlyPositionsCannotIdentifySnapshotOrChangeReceipts() {
        var store = mock(MongoNestFullLoadStore.class);
        when(store.recoveryKeys("view", "id")).thenReturn(Set.of("inherited"));
        var load = delivery().new Bound(store, () -> {});
        var token = new ChainPosition(null, "source-token");
        var snapshot = new ChainPosition(SourceOrder.snapshotRow(1), null);
        var row = Envelope.insert(1, "doc", Map.of("id", 1), null);
        load.protect(List.of(row.withPositions(Map.of("orders", token)))).run();
        assertThat(load.dispatch(List.of(row.withPositions(Map.of("orders", token))))).isNull();
        assertThat(load.dispatch(List.of(row.withPositions(Map.of("orders", snapshot, "items", token))))).isNull();
        verify(store).recoveryKeys("view", "id");
        verifyNoMoreInteractions(store);
    }

    @Test void aCoveredChildRequiresTheOriginalCaptureIdentityAndFullLoadFloor() {
        var context = new SrsConsumerContext(new SrsConsumerKey("physical-chain", "flow", "left"), 7);
        var member = new SrsConsumerMembership(context, 1, false, Set.of("orders", "items"), CLAIM);
        var run = SrsConsumerRun.of(SCOPE, member);
        var logged = Map.of("left", new PipelineCaptureBindings.LoggedSource(
                run, 11, Map.of("orders", 4L, "items", 13L), "canonical", "prepared-capture"));
        var prepared = new PipelineCaptureBindings(ORIGINAL, logged, Map.of(), Map.of(), true, null, Set.of(),
                Map.of("root", List.of(coveredChild(run, "prepared-capture", 13, 11))));
        assertThat(prepared.nestSnapshots()).containsOnlyKeys("root");
        assertThat(prepared.replicaCoveredTables("left")).containsExactly("items");
        assertThat(prepared.replicaCoveredTables("other")).isEmpty();
        for (var changed : List.of(coveredChild(run, "other-capture", 13, 11),
                coveredChild(run, "prepared-capture", 14, 11), coveredChild(run, "prepared-capture", 13, 12))) {
            assertThatThrownBy(() -> new PipelineCaptureBindings(ORIGINAL, logged, Map.of(), Map.of(), true,
                    null, Set.of(), Map.of("root", List.of(changed))))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
        }
    }

    private static ScopedNestReplicaLookups.SnapshotInput coveredChild(
            SrsConsumerRun run, String capture, long floor, long epoch) {
        return new ScopedNestReplicaLookups.SnapshotInput(new ScopedNestReplicaLookups.Input(
                run, "source", capture, "sales", "", "items", floor, 1, List.of("id"), "source_id"),
                1, "items", 2, epoch, 100, 10000);
    }

    @Test void snapshotHandoffDistinguishesQuietTrimmedAndMissingFirstChanges() {
        var log = org.mockito.Mockito.mock(SrsLogStore.class);
        org.mockito.Mockito.when(log.readBatch("items-ring", 101L, 1)).thenReturn(
                new SrsLogBatch(new SrsLogBounds(100, 100), Map.of()),
                new SrsLogBatch(new SrsLogBounds(102, 101), Map.of()),
                new SrsLogBatch(new SrsLogBounds(102, 100), Map.of()));
        ScopedPipelineCaptureCoordinator.requireLoadWindow(log, "items-ring", 100);
        assertThatThrownBy(() -> ScopedPipelineCaptureCoordinator.requireLoadWindow(log, "items-ring", 100))
                .isInstanceOfSatisfying(TapstateException.class, failure -> assertThat(failure.code())
                        .isEqualTo(io.tapstate.runtime.srs.CaptureError.SRS_RESUME_WINDOW_EXPIRED));
        assertThatThrownBy(() -> ScopedPipelineCaptureCoordinator.requireLoadWindow(log, "items-ring", 100))
                .isInstanceOfSatisfying(TapstateException.class, failure -> assertThat(failure.code())
                        .isEqualTo(io.tapstate.runtime.srs.CaptureError.RECOVERY_LOG_GAP));
    }

    @Test void oneBoundedPipelineCannotMixOrdersOrBorrowSharedConsumerAuthority() {
        assertThatThrownBy(() -> new PipelineCaptureBindings(ORIGINAL,Map.of(),Map.of(),Map.of("left",bounded(11),"right",bounded(12)),true)).isInstanceOf(TapstateException.class);
        var membership=new SrsConsumerMembership(new SrsConsumerContext(new SrsConsumerKey("same-chain","flow","left"),7),1,false,Set.of("orders"),CLAIM);
        var source=new PipelineCaptureBindings.LoggedSource(SrsConsumerRun.of(SCOPE,membership),11,Map.of("orders",-1L));
        assertThatThrownBy(() -> new PipelineCaptureBindings(ORIGINAL,Map.of("left",source),Map.of(),Map.of("right",bounded(11)),true)).isInstanceOf(TapstateException.class);
    }
}
