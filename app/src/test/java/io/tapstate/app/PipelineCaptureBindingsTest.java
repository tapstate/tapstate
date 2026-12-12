package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;

class PipelineCaptureBindingsTest {
    private static final PipelineIntentScope SCOPE=new PipelineIntentScope("cluster",1,"cache","flow",7);
    private static final WorkloadClaimFence CLAIM=new WorkloadClaimFence(new WorkloadClaimKey("cluster",WorkloadClaimType.PIPELINE_ACTUATION,"flow"),new WorkloadOwner("node","boot"),3,8,2);
    private static final ExecutionFence ORIGINAL=new ExecutionFence(SCOPE,CLAIM);
    private static PipelineCaptureBindings.SnapshotOnlySource bounded(long epoch) { return new PipelineCaptureBindings.SnapshotOnlySource("same-chain",Set.of("orders"),epoch); }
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
