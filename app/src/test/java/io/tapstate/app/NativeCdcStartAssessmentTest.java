package io.tapstate.app;

import io.tapstate.adapters.pdk.ConnectorRef;
import io.tapstate.adapters.pdk.LocalConnectorArtifacts;
import io.tapstate.control.core.CdcStartEvidence.PathEvidence;
import io.tapstate.control.core.CdcStartEvidence.Requirement;
import io.tapstate.control.core.StartFinding;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.event.CdcEventCapability;
import io.tapstate.core.event.CdcEventCapability.BeforeImage;
import io.tapstate.core.event.CdcEventCapability.Emission;
import io.tapstate.core.event.Op;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.SourceResource;
import io.tapstate.runtime.srs.MiningChainId;
import io.tapstate.spi.capture.CaptureConfig;
import io.tapstate.spi.store.ConsumerOffset;
import io.tapstate.spi.store.ConsumerProgressKind;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.SrsCdcCapabilityRange;
import io.tapstate.spi.store.SrsChainState;
import io.tapstate.spi.store.SrsConsumerContext;
import io.tapstate.spi.store.SrsConsumerKey;
import io.tapstate.spi.store.SrsConsumerProgress;
import io.tapstate.spi.store.SrsConsumerStore;
import io.tapstate.spi.store.SrsLogBounds;
import io.tapstate.spi.store.SrsLogStore;
import io.tapstate.spi.store.SrsStores;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class NativeCdcStartAssessmentTest {
    @ParameterizedTest
    @CsvSource({"9, true, true, BLOCK", "10, true, true, PASS", "9, false, true, WARN", "9, true, false, WARN"})
    void slowBindingDoesNotHideACompletedConflictFromAnotherBinding(
            long doneThrough, boolean covered, boolean sameBinding, String expected) throws Exception {
        var pipeline = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: pipeline
                source: [a, b]
                """);
        var scope = new PipelineIntentScope("cluster", 1, "cache", pipeline.id(), 1);
        var store = mock(ThreeLayerStorePort.class);
        when(store.cdcStartAdmissionEnabled()).thenReturn(true);
        when(store.sharedStartSource(any(PipelineResource.class), any(io.tapstate.core.model.SourceRef.class))).thenReturn(true);
        var local = mock(LocalConnectorArtifacts.class);
        var artifact = mock(ConnectorRef.class);
        when(local.resolve("test")).thenReturn(artifact);
        when(artifact.contentHash()).thenReturn("artifact");
        var a = input("a");
        var b = input("b");
        var stalled = new CountDownLatch(1);
        var released = new CountDownLatch(1);
        when(store.startPlanningDescriptor(scope, pipeline, a.source(), a.selection())).thenAnswer(call -> {
            if (!stalled.await(3, TimeUnit.SECONDS)) throw new AssertionError("the second binding was not started");
            return Optional.of(a.selection());
        });
        when(store.startPlanningDescriptor(scope, pipeline, b.source(), b.selection())).thenAnswer(call -> {
            stalled.countDown();
            released.await();
            return Optional.empty();
        });
        when(store.startReadsSameCapture(scope, a.selection(), a.selection(), "artifact")).thenReturn(true, sameBinding);
        var consumers = mock(SrsConsumerStore.class);
        var log = mock(SrsLogStore.class);
        when(store.startPlanningSrs()).thenReturn(new SrsStores(mock(io.tapstate.spi.store.SrsChainStore.class),
                mock(io.tapstate.spi.store.SrsModelStore.class), log, consumers));
        var cursorKey = new SrsConsumerKey("a", pipeline.id(), "a");
        var cursor = new ConsumerOffset(cursorKey.consumerId(), Map.of("orders", 99L), null, List.of(),
                null, 0, Map.of(), ConsumerProgressKind.SRS);
        var progress = new SrsConsumerProgress(new SrsConsumerContext(cursorKey, 1), 1, 1,
                cursor, null, null, Map.of("orders", doneThrough));
        var chain = new SrsChainState("a", "capture", null, 1, Set.of("orders"), Set.of("orders"), 0, null, null, 1, 1);
        when(consumers.planningProgress(scope, "a", Set.of("a")))
                .thenReturn(Optional.of(new SrsConsumerStore.PlanningProgress(chain, List.of(progress))));
        String ring = a.selection().ringName("orders");
        when(log.bounds(ring)).thenReturn(new SrsLogBounds(10, -1));
        var fence = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.CAPTURE, "capture"),
                new WorkloadOwner("node", "boot"), 1, 0, 1);
        when(log.cdcCapabilityRanges(ring, 10, 10)).thenReturn(covered
                ? List.of(new SrsCdcCapabilityRange(10, 10, 1, fence,
                        Map.of(Op.UPDATE, new CdcEventCapability(Emission.SUPPORTED, BeforeImage.NONE))))
                : List.of());
        when(log.activeCdcCapabilities(ring, 1))
                .thenReturn(Map.of(Op.UPDATE, new CdcEventCapability(Emission.SUPPORTED, BeforeImage.FULL)));
        try {
            var clock = Clock.systemUTC();
            var findings = new NativeCdcStartAssessment(store, pipeline, scope, () -> {}, local, () -> List.of(a, b))
                    .evaluate(clock, clock.instant().plusSeconds(2), false);
            assertThat(findings).filteredOn(finding -> "b".equals(finding.params().get("source")))
                    .singleElement().satisfies(finding -> {
                        assertThat(finding.behavior()).isEqualTo(StartFinding.Behavior.WARN);
                        assertThat(finding.params()).containsEntry("reason", "deadline-exceeded");
                    });
            var selected = findings.stream().filter(finding -> "a".equals(finding.params().get("source"))).toList();
            if ("PASS".equals(expected)) {
                assertThat(selected).isEmpty();
                verify(log, never()).cdcCapabilityRanges(ring, 10, 10);
            } else {
                assertThat(selected).singleElement().satisfies(finding -> {
                    assertThat(finding.behavior()).isEqualTo(StartFinding.Behavior.valueOf(expected));
                    if ("BLOCK".equals(expected)) assertThat(finding.params()).containsEntry("first", 10L);
                });
                verify(log).cdcCapabilityRanges(ring, 10, 10);
            }
            verify(log).bounds(ring);
        } finally {
            released.countDown();
        }
    }

    private static StoreBackedDagSource.CdcStartInput input(String binding) {
        var required = new CdcUnwindRequirements.Subject(binding, "expand", Op.UPDATE, "items",
                Requirement.FULL_OLD_ROW, PathEvidence.AVAILABLE);
        var selection = new SourceCaptureResolution(binding, new CaptureConfig("test", Map.of(), List.of("orders")),
                List.of("orders"), null, new MiningChainId(binding));
        var source = new SourceResource(binding, null, "test", Map.of(), null, null, null, null);
        return new StoreBackedDagSource.CdcStartInput(required, "orders", selection, source);
    }
}
