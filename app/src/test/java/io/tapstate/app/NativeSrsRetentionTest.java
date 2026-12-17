package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import io.tapstate.runtime.srs.NativeSrsCaptureRunUnit;
import io.tapstate.spi.store.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class NativeSrsRetentionTest {

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"P1D,1", "PT48H,2", "PT24H0.1S,2", "P2W,14", "1w,7", "12h,1", "25h,2", "48h,2", "3d,3", "4,4"})
    void supportedRetentionValuesKeepTheirSafeDayBoundary(String value, int expected) {
        var source = new io.tapstate.core.model.SourceResource("source", null, "mysql", Map.of(),
                io.tapstate.core.model.SourceMode.CDC, null, new io.tapstate.core.model.Srs(null, value, null, null, true), null);
        assertThat(ScopedPipelineCaptureCoordinator.retentionDays(source)).isEqualTo(expected);
    }

    @org.junit.jupiter.params.ParameterizedTest @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
    void originalTailIsRetainedAcrossFailedUnitCloseAndPostOpenGuardLoss(boolean loseGuard) {
        var scope=new CacheBusinessScope("cluster",1,"cache");var chains=mock(SrsChainStore.class);var models=mock(SrsModelStore.class);
        when(chains.guardedBy(any())).thenReturn(chains);when(models.guardedBy(any())).thenReturn(models);
        var consumers=mock(SrsConsumerStore.class);when(consumers.guardedBy(any())).thenReturn(consumers);
        var stores=new SrsStores(chains,models,mock(SrsLogStore.class),consumers);
        var opened=new SrsChainState("chain","capture",null,1,Set.of("orders"),Set.of("orders"),0,null,null,0,0);
        when(chains.load("chain")).thenReturn(Optional.of(opened));
        var claim=new WorkloadClaimFence(new WorkloadClaimKey("cluster",WorkloadClaimType.CAPTURE,"capture"),new WorkloadOwner("node","boot"),1,1,1);
        var active=new java.util.concurrent.atomic.AtomicBoolean(true);var allowClose=new java.util.concurrent.atomic.AtomicBoolean();var closes=new java.util.concurrent.atomic.AtomicInteger();
        var pending=new IllegalStateException("original source is still ending");
        var source=new io.tapstate.spi.capture.Subscription(){public void close(){closes.incrementAndGet();if(!allowClose.get())throw pending;}};
        var port=mock(io.tapstate.spi.capture.CapturePort.class);
        when(port.cdc(any(),any(),any(),any())).thenCallRealMethod();
        when(port.cdc(any(),any(),any())).thenAnswer(call -> {if(loseGuard)active.set(false);return source;});
        var runtime=new NativeSrsCaptureRunUnit(scope,stores,mock(HazelcastInstance.class));
        Runnable guard=() -> {if(!active.get())throw new io.tapstate.core.common.TapstateException(IoError.WORKLOAD_CLAIM_FENCED,Map.of(),null);};
        try {
            if(loseGuard)assertThatThrownBy(() -> runtime.startTail(scope,opened,claim,new io.tapstate.spi.capture.CaptureConfig("fixture",Map.of(),List.of("orders")),io.tapstate.spi.capture.CaptureStart.present(),writer -> port,guard)).isInstanceOf(io.tapstate.core.common.TapstateException.class);
            else runtime.startTail(scope,opened,claim,new io.tapstate.spi.capture.CaptureConfig("fixture",Map.of(),List.of("orders")),io.tapstate.spi.capture.CaptureStart.present(),writer -> port,guard);
            assertThatThrownBy(runtime::close).isSameAs(pending);int before=closes.get();allowClose.set(true);runtime.close();assertThat(closes.get()).isGreaterThan(before);
        } finally {allowClose.set(true);runtime.close();}
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"", "0", "-1h", "PT0S", "P1M", "w", "unrecognized", "9999999999999999999w"})
    void invalidOrOverflowingDurationsCannotAuthorizeTrimming(String value) {
        var source = new io.tapstate.core.model.SourceResource("source", null, "mysql", Map.of(),
                io.tapstate.core.model.SourceMode.CDC, null, new io.tapstate.core.model.Srs(null, value, null, null, true), null);
        assertThat(ScopedPipelineCaptureCoordinator.retentionDays(source)).isNull();
    }

    @Test void unrecognizedRetentionOnlySuspendsTimeTrimmingOnTheAffectedTables() {
        var tables = Set.of("orders", "customers");
        var chain = new SrsChainState("chain", "capture", "7d", 1, tables, tables, 0, null, null, 0, 0);
        var snapshot = new SrsConsumerStore.RetentionSnapshot(chain, List.of(),
                new SrsRetentionPolicy(3, Map.of("orders", 7, "customers", 5), false));
        var valid = new ScopedPipelineCaptureCoordinator.SourceLogDemand(tables, 2);
        var unknown = new ScopedPipelineCaptureCoordinator.SourceLogDemand(Set.of("orders"), null);
        assertThat(ScopedPipelineCaptureCoordinator.scopedRetentionDays(
                Map.of("valid", valid, "unknown", unknown), snapshot, null)).contains(Map.of("customers", 2));
        assertThat(ScopedPipelineCaptureCoordinator.scopedRetentionDays(
                Map.of("unknown", unknown), snapshot, null)).isEmpty();
    }

    @Test void aPublishedAliasResolvesToItsSavedSourceBeforeMatchingRetention() {
        var alias = io.tapstate.core.model.SourceRef.of("mongo-source", true, Map.of(), "input");
        var pipeline = new io.tapstate.core.model.PipelineResource("copy", null, List.of(alias), null, null, null, null, null);
        var key = new SrsConsumerKey("chain", "copy", "input");
        assertThat(ScopedPipelineCaptureCoordinator.retentionSourceId(key, Map.of("copy", pipeline))).isEqualTo("mongo-source");
        assertThat(ScopedPipelineCaptureCoordinator.retentionSourceId(
                new SrsConsumerKey("chain", "copy", "old-alias"), Map.of("copy", pipeline))).isNull();
    }

    @Test void aliasRetentionUsesTheLargestVerifiedDemandForServingTables() {
        var alias = io.tapstate.core.model.SourceRef.of("mongo-source", true, Map.of(), "input");
        var pipeline = new io.tapstate.core.model.PipelineResource("copy", null, List.of(alias), null, null, null, null, null);
        var artifacts = mock(ArtifactStore.class);
        when(artifacts.getAll(Set.of("copy"))).thenReturn(Map.of("copy", pipeline));
        var key = new SrsConsumerKey("chain", "copy", "input");
        var fence = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, "copy"),
                new WorkloadOwner("member", "boot"), 1, 1, 1);
        var membership = new SrsConsumerMembership(new SrsConsumerContext(key, 1), 1, false, Set.of("orders"), fence);
        String pipelineHash = io.tapstate.core.model.canonical.CanonicalHash.of(pipeline);
        String sourceHash = "a".repeat(64);
        var sourceProof = new SrsConsumerStore.RetainedSource(pipelineHash, sourceHash);
        var consumer = new SrsConsumerStore.RetentionConsumer(membership, Map.of("orders", 2L), sourceProof);
        var chain = new SrsChainState("chain", "capture", "7d", 1, Set.of("orders"), Set.of("orders"), 0, null, null, 1, 1);
        var snapshot = new SrsConsumerStore.RetentionSnapshot(chain, List.of(consumer));
        var source = new ScopedPipelineCaptureCoordinator.SourceLogDemand(Set.of("orders", "unpublished"), 3, sourceHash);
        var peer = new ScopedPipelineCaptureCoordinator.SourceLogDemand(Set.of("orders"), 7);

        assertThat(ScopedPipelineCaptureCoordinator.scopedRetentionDays(
                Map.of("mongo-source", source, "peer", peer), snapshot, artifacts)).contains(Map.of("orders", 7));
        assertThat(ScopedPipelineCaptureCoordinator.scopedRetentionDays(
                Map.of("mongo-source", source), snapshot, artifacts)).contains(Map.of("orders", 3));
        assertThat(ScopedPipelineCaptureCoordinator.scopedRetentionDays(
                Map.of("mongo-source", new ScopedPipelineCaptureCoordinator.SourceLogDemand(Set.of("orders"), null)),
                snapshot, artifacts)).isEmpty();
        assertThat(ScopedPipelineCaptureCoordinator.scopedRetentionDays(
                Map.of("mongo-source", new ScopedPipelineCaptureCoordinator.SourceLogDemand(Set.of("unpublished"), 3)),
                snapshot, artifacts)).isEmpty();
        assertThat(ScopedPipelineCaptureCoordinator.scopedRetentionDays(
                Map.of("input", source), snapshot, null)).contains(Map.of("orders", 3));

        assertThat(ScopedPipelineCaptureCoordinator.scopedRetentionDays(Map.of("mongo-source", source),
                new SrsConsumerStore.RetentionSnapshot(chain, List.of()), artifacts)).contains(Map.of("orders", 3));
        var editedSource = new ScopedPipelineCaptureCoordinator.SourceLogDemand(Set.of("orders"), 8, "b".repeat(64));
        assertThat(ScopedPipelineCaptureCoordinator.scopedRetentionDays(
                Map.of("mongo-source", editedSource), snapshot, artifacts)).contains(Map.of("orders", 8));

        var renamed = io.tapstate.core.model.SourceRef.of("mongo-source", true, Map.of(), "input2");
        when(artifacts.getAll(Set.of("copy"))).thenReturn(Map.of("copy",
                new io.tapstate.core.model.PipelineResource("copy", null, List.of(renamed), null, null, null, null, null)));
        assertThat(ScopedPipelineCaptureCoordinator.scopedRetentionDays(
                Map.of("mongo-source", source, "peer", peer), snapshot, artifacts)).contains(Map.of("orders", 7));

        var originalId = new SourceBindingIdentity("mongo-source", UUID.randomUUID().toString(), 1);
        var named = new SrsConsumerMembership(membership.context(), 1, false, membership.tables(), fence, originalId);
        var retained = new SrsConsumerStore.RetentionSnapshot(chain,
                List.of(new SrsConsumerStore.RetentionConsumer(named, Map.of("orders", 2L))));
        var reduced = new ScopedPipelineCaptureCoordinator.SourceLogDemand(Set.of("orders"), 3,
                "c".repeat(64), originalId.incarnation());
        assertThat(ScopedPipelineCaptureCoordinator.scopedRetentionDays(
                Map.of("mongo-source", reduced), retained, artifacts)).contains(Map.of("orders", 3));
        var replaced = new ScopedPipelineCaptureCoordinator.SourceLogDemand(Set.of("orders"), 3,
                reduced.sourceHash(), UUID.randomUUID().toString());
        assertThat(ScopedPipelineCaptureCoordinator.scopedRetentionDays(
                Map.of("mongo-source", replaced), retained, artifacts)).isEmpty();

        var unproved = new SrsConsumerStore.RetentionConsumer(membership, Map.of("orders", 2L));
        assertThat(ScopedPipelineCaptureCoordinator.scopedRetentionDays(Map.of("input", peer),
                new SrsConsumerStore.RetentionSnapshot(chain, List.of(unproved)), artifacts)).isEmpty();
    }

    @Test void aConsumerDetachedAfterTheTopologyReadDoesNotFailOtherReaders() {
        var scope=new CacheBusinessScope("cluster",1,"cache");var chains=mock(SrsChainStore.class);
        var models=mock(SrsModelStore.class);var log=mock(SrsLogStore.class);var consumers=mock(SrsConsumerStore.class);
        when(consumers.retentionSnapshot(anyString(),any(SrsChainStore.class))).thenCallRealMethod();
        when(consumers.retentionFloors(anyString(),any(SrsChainStore.class))).thenCallRealMethod();
        when(chains.guardedBy(any())).thenReturn(chains);when(models.guardedBy(any())).thenReturn(models);when(consumers.guardedBy(any())).thenReturn(consumers);
        var owner=new WorkloadOwner("node","boot");
        var capture=new WorkloadClaimFence(new WorkloadClaimKey("cluster",WorkloadClaimType.CAPTURE,"capture"),owner,1,1,1);
        var members=new ArrayList<SrsConsumerMembership>();
        for(String id:List.of("a","b")) {
            var context=new SrsConsumerContext(new SrsConsumerKey("chain",id,"source"),1);
            var claim=new WorkloadClaimFence(new WorkloadClaimKey("cluster",WorkloadClaimType.PIPELINE_ACTUATION,id),owner,1,1,1);
            members.add(new SrsConsumerMembership(context,1,false,Set.of("orders"),claim));
        }
        when(chains.load("chain")).thenReturn(Optional.of(new SrsChainState("chain","capture",null,1,Set.of("orders"),Set.of("orders"),0,null,null,2,2)));
        when(consumers.attached("chain")).thenReturn(new SrsConsumerTopology(scope,"chain",2,members));
        // The adapter returns empty only after a coherent detached relation; a corrupt attached cursor throws.
        when(consumers.progress(members.getFirst().context())).thenReturn(Optional.empty());
        try(var runtime=new NativeSrsCaptureRunUnit(scope,new SrsStores(chains,models,log,consumers),mock(HazelcastInstance.class))) {
            assertThatCode(() -> runtime.retain(scope,"chain",capture,() -> {})).doesNotThrowAnyException();
        }
        verify(log,never()).trim(anyString(),anyLong(),any());verify(models,never()).reclaim(anyString(),any());
        verify(consumers).progress(members.getFirst().context());
    }
}
