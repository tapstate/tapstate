package io.tapstate.app;

import io.tapstate.adapters.pdk.ConnectorRef;
import io.tapstate.adapters.pdk.LocalConnectorArtifacts;
import io.tapstate.adapters.pdk.Synthetic;
import io.tapstate.control.core.CdcStartEvidence.PathEvidence;
import io.tapstate.control.core.CdcStartEvidence.Requirement;
import io.tapstate.control.core.StartFinding;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.event.CdcEventCapability.BeforeImage;
import io.tapstate.core.event.CdcEventCapability.Emission;
import io.tapstate.core.event.CdcEventCapability;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.SourceResource;
import io.tapstate.runtime.srs.MiningChainId;
import io.tapstate.spi.capture.CaptureConfig;
import io.tapstate.spi.store.ConsumerOffset;
import io.tapstate.spi.store.ConsumerProgressKind;
import io.tapstate.spi.store.DirectChannelProgress;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.RequiredNoteScope;
import io.tapstate.spi.store.RequiredNoteStore;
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
import java.nio.file.Path;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class NativeCdcStartAssessmentTest {
    @ParameterizedTest
    @CsvSource({"9, true, true, BLOCK, false", "10, true, true, PASS, false", "9, false, true, WARN, false",
            "9, true, false, WARN, false", "9, true, true, BLOCK, true", "9, true, false, WARN, true"})
    void slowBindingDoesNotHideACompletedConflictFromAnotherBinding(
            long doneThrough, boolean covered, boolean sameBinding, String expected, boolean upgraded) throws Exception {
        var pipeline = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: pipeline
                source: [a, b]
                """);
        var scope = new PipelineIntentScope("cluster", 1, "cache", pipeline.id(), 1);
        var store = mock(ThreeLayerStorePort.class);
        when(store.cdcStartAdmissionEnabled()).thenReturn(true);
        when(store.sharedStartSource(any(PipelineResource.class), any(SourceRef.class))).thenReturn(true);
        var local = mock(LocalConnectorArtifacts.class);
        var artifact = mock(ConnectorRef.class);
        when(local.resolve("test")).thenReturn(artifact);
        when(artifact.contentHash()).thenReturn(upgraded ? "upgraded" : "artifact");
        var a = input("a");
        var pinned = mock(io.tapstate.spi.store.ConnectorRunBindings.Binding.class);
        when(pinned.chainId()).thenReturn("a");
        when(pinned.sha256()).thenReturn("artifact");
        if (upgraded) when(store.captureBinding(scope, a.selection())).thenReturn(pinned);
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

    @Test
    void callerInterruptionCancelsTheProbeWithoutWaitingForConnectorCleanup() throws Exception {
        var pipeline = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: pipeline
                source: [a]
                """);
        var scope = new PipelineIntentScope("cluster", 1, "cache", pipeline.id(), 1);
        var store = mock(ThreeLayerStorePort.class);
        when(store.cdcStartAdmissionEnabled()).thenReturn(true);
        var entered = new CountDownLatch(1);
        var cancelled = new CountDownLatch(1);
        var cleanup = new CountDownLatch(1);
        when(store.sharedStartSource(any(PipelineResource.class), any(SourceRef.class))).thenAnswer(call -> {
            entered.countDown();
            try {
                cleanup.await();
            } catch (InterruptedException stopping) {
                cancelled.countDown();
                cleanup.await();
            }
            return false;
        });
        var assessment = new NativeCdcStartAssessment(store, pipeline, scope, () -> {}, null,
                () -> List.of(input("a")));
        var callerResult = new FutureTask<>(() -> {
            var clock = Clock.systemUTC();
            var findings = assessment.evaluate(clock, clock.instant().plusSeconds(20), false);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
            return findings;
        });
        var caller = Thread.startVirtualThread(callerResult);
        try {
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            caller.interrupt();
            assertThat(callerResult.get(3, TimeUnit.SECONDS)).singleElement().satisfies(finding -> {
                assertThat(finding.behavior()).isEqualTo(StartFinding.Behavior.WARN);
                assertThat(finding.params()).containsEntry("reason", "interrupted");
            });
            assertThat(cancelled.await(3, TimeUnit.SECONDS)).isTrue();
        } finally {
            cleanup.countDown();
            caller.interrupt();
        }
    }

    @Test
    void directAdmissionUsesTheSelectedReaderAndDiscardsProofAfterARebind(@TempDir Path dir) {
        var pipeline = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: pipeline
                source: [{ id: a, srs: false }]
                settings: { read_mode: cdc_only, start_from: earliest }
                """);
        var scope = new PipelineIntentScope("cluster", 1, "cache", pipeline.id(), 1);
        var store = mock(ThreeLayerStorePort.class);
        when(store.cdcStartAdmissionEnabled()).thenReturn(true);
        var local = mock(LocalConnectorArtifacts.class);
        String channel = "cdc.direct.admission." + UUID.randomUUID();
        var jar = Synthetic.cdcCapabilityProbeSource(dir, channel);
        var original = new ConnectorRef(List.of(jar), "synthetic.CapabilityProbe", "2.0.12", null,
                null, "original", false);
        var changed = new ConnectorRef(original.classpath(), original.className(), original.pdkApiVersion(),
                null, null, "replacement", false);
        when(local.resolve("test")).thenReturn(original);
        var notes = mock(RequiredNoteStore.class);
        when(notes.guardedBy(any())).thenReturn(notes);
        var global = ThreeLayerStorePort.startGlobalNotes(scope);
        when(notes.open(global)).thenReturn(new RequiredNoteScope(global, 1));
        when(store.startPlanningNotes()).thenReturn(notes);
        var subject = input("a");
        var clock = Clock.systemUTC();
        var assessment = new NativeCdcStartAssessment(store, pipeline, scope, () -> {}, local, () -> List.of(subject));
        try {
            assertThat(assessment.evaluate(clock, clock.instant().plusSeconds(10), false)).isEmpty();
            assertThat(System.getProperty(channel)).startsWith("EARLIEST:").endsWith(":[orders]");
            when(local.resolve("test")).thenReturn(original, changed);
            assertThat(assessment.evaluate(clock, clock.instant().plusSeconds(10), false))
                    .singleElement().satisfies(f -> {
                        assertThat(f.behavior()).isEqualTo(StartFinding.Behavior.WARN);
                        assertThat(f.params()).containsEntry("reason", "evidence-unverified");
                    });
        } finally {
            System.clearProperty(channel);
        }
    }

    @Test
    void aPlanningReadFailureRetainsItsCodeWhileProgrammingErrorsEscapeTheCheck() {
        var pipeline = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: pipeline
                source: [a]
                """);
        var scope = new PipelineIntentScope("cluster", 1, "cache", pipeline.id(), 1);
        var store = mock(ThreeLayerStorePort.class);
        when(store.cdcStartAdmissionEnabled()).thenReturn(true);
        var subject = input("a");
        var unavailable = new TapstateException(IoError.WORKLOAD_CLAIM_FENCED,
                Map.of(), null);
        var defect = new IllegalStateException("invalid planning invariant");
        var fatal = new AssertionError("failed invariant");
        when(store.sharedStartSource(any(PipelineResource.class), any(SourceRef.class)))
                .thenThrow(unavailable).thenThrow(defect).thenThrow(fatal);
        var assessment = new NativeCdcStartAssessment(store, pipeline, scope, () -> {}, null, () -> List.of(subject));
        var clock = Clock.systemUTC();
        assertThat(assessment.evaluate(clock, clock.instant().plusSeconds(5), false)).singleElement()
                .satisfies(f -> assertThat(f.params()).containsEntry("reason", "read-unavailable")
                        .containsEntry("reasonCode", unavailable.code().code()));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> assessment.evaluate(clock, clock.instant().plusSeconds(5), false))
                .isSameAs(defect);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> assessment.evaluate(clock, clock.instant().plusSeconds(5), false))
                .isSameAs(fatal);
    }

    @ParameterizedTest
    @ValueSource(strings = {"fresh-snapshot", "no-token", "unconfirmed", "snapshot-boundary", "no-notes"})
    void anUnresolvedPrivateReaderCannotBeUsedAsNewCdcEvidence(String state) {
        var pipeline = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: pipeline
                source: [{ id: a, srs: false }]
                """);
        var scope = new PipelineIntentScope("cluster", 1, "cache", pipeline.id(), 1);
        var store = mock(ThreeLayerStorePort.class);
        when(store.cdcStartAdmissionEnabled()).thenReturn(true);
        var local = mock(LocalConnectorArtifacts.class);
        var ref = mock(ConnectorRef.class);
        when(local.resolve("test")).thenReturn(ref);
        when(ref.contentHash()).thenReturn("bound");
        var in = input("a");
        if (!state.equals("fresh-snapshot")) {
            var progress = mock(DirectChannelProgress.class);
            if (!state.equals("no-token")) when(progress.resumeToken()).thenReturn("original-position");
            var cursor = mock(ConsumerOffset.class);
            when(progress.cursor()).thenReturn(cursor);
            if (state.equals("snapshot-boundary") || state.equals("no-notes")) {
                long sequence = state.equals("snapshot-boundary") ? SourceOrder.SNAPSHOT_SEQ : 7L;
                when(cursor.sinkAcked()).thenReturn(new ChainPosition(
                        new SourceOrder(1, sequence), "confirmed"));
            }
            when(store.startPlanningDirect(any())).thenReturn(Optional.of(progress));
        }
        var clock = Clock.systemUTC();
        var assessment = new NativeCdcStartAssessment(store, pipeline, scope, () -> {}, local, () -> List.of(in));
        assertThat(assessment.evaluate(clock, clock.instant().plusSeconds(5), false)).singleElement().satisfies(f -> {
            assertThat(f.behavior()).isEqualTo(StartFinding.Behavior.WARN);
            assertThat(f.params()).containsEntry("source", "a").containsEntry("reason", "evidence-unverified");
        });
        verify(store, never()).startPlanningNotes();
        verify(store, org.mockito.Mockito.times(state.equals("no-notes") ? 1 : 0))
                .startPlanningDirectNotes(scope, in.selection(), "bound");
    }

    @Test
    void directMultiSourceAndAliasedPipelineResolvesPerSourceStartFrom(@TempDir Path dir) {
        var pipeline = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: pipeline
                source:
                  - { id: a, srs: false, start_from: earliest }
                  - { id: a, as: a_live, srs: false, start_from: latest }
                  - { id: b, srs: false }
                settings: { read_mode: cdc_only, start_from: "2026-12-14T10:00:00Z" }
                """);
        var scope = new PipelineIntentScope("cluster", 1, "cache", pipeline.id(), 1);
        var store = mock(ThreeLayerStorePort.class);
        when(store.cdcStartAdmissionEnabled()).thenReturn(true);
        var local = mock(LocalConnectorArtifacts.class);
        String channelA = "cdc.direct.multi.a." + UUID.randomUUID();
        String channelB = "cdc.direct.multi.b." + UUID.randomUUID();
        var jarA = Synthetic.cdcCapabilityProbeSource(dir.resolve("a"), channelA);
        var jarB = Synthetic.cdcCapabilityProbeSource(dir.resolve("b"), channelB);
        var refA = new ConnectorRef(List.of(jarA), "synthetic.CapabilityProbe", "2.0.12", null, null, "hash-a", false);
        var refB = new ConnectorRef(List.of(jarB), "synthetic.CapabilityProbe", "2.0.12", null, null, "hash-b", false);
        when(local.resolve("conn_a")).thenReturn(refA);
        when(local.resolve("conn_b")).thenReturn(refB);
        var notes = mock(RequiredNoteStore.class);
        when(notes.guardedBy(any())).thenReturn(notes);
        var global = ThreeLayerStorePort.startGlobalNotes(scope);
        when(notes.open(global)).thenReturn(new RequiredNoteScope(global, 1));
        when(store.startPlanningNotes()).thenReturn(notes);
        var clock = Clock.systemUTC();
        try {
            var inputA = inputFor("a", "a", "conn_a");
            var inputAlias = inputFor("a_live", "a", "conn_a");
            var inputB = inputFor("b", "b", "conn_b");

            assertThat(new NativeCdcStartAssessment(store, pipeline, scope, () -> {}, local, () -> List.of(inputA))
                    .evaluate(clock, clock.instant().plusSeconds(10), false)).isEmpty();
            assertThat(System.getProperty(channelA)).startsWith("EARLIEST:null:");

            assertThat(new NativeCdcStartAssessment(store, pipeline, scope, () -> {}, local, () -> List.of(inputAlias))
                    .evaluate(clock, clock.instant().plusSeconds(10), false)).isEmpty();
            assertThat(System.getProperty(channelA)).startsWith("LATEST:null:");

            assertThat(new NativeCdcStartAssessment(store, pipeline, scope, () -> {}, local, () -> List.of(inputB))
                    .evaluate(clock, clock.instant().plusSeconds(10), false)).isEmpty();
            long expectedMillis = java.time.Instant.parse("2026-12-14T10:00:00Z").toEpochMilli();
            assertThat(System.getProperty(channelB)).startsWith("TIMESTAMP:" + expectedMillis + ":");
        } finally {
            System.clearProperty(channelA);
            System.clearProperty(channelB);
        }
    }

    private static StoreBackedDagSource.CdcStartInput inputFor(String binding, String sourceId, String connectorId) {
        var required = new CdcUnwindRequirements.Subject(binding, "expand", Op.UPDATE, "items",
                Requirement.FULL_OLD_ROW, PathEvidence.AVAILABLE);
        var selection = new SourceCaptureResolution(binding, new CaptureConfig(connectorId, Map.of(), List.of("orders")),
                List.of("orders"), null, new MiningChainId(sourceId));
        var source = new SourceResource(sourceId, null, connectorId, Map.of(), null, null, null, null);
        return new StoreBackedDagSource.CdcStartInput(required, "orders", selection, source);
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
