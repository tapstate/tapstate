package io.tapstate.app;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoCacheNodeMetricsStore;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.control.core.*;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.*;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.spi.store.*;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

class ThreeLayerObservationTest {
    @ParameterizedTest @ValueSource(booleans = {false, true})
    void aStopAfterAnUnpreparedFirstStartLeavesARealRetryOrPendingClear(boolean purge) {
        var f = new Fixture();
        var preparation = new PipelinePreparation("pipeline", 1,
                PipelinePreparation.Phase.UNASSIGNED, null, null, null);
        var header = new AtomicReference<>(new MongoConfigurationDomain.PipelineDisplayHeader(f.mapping.get(), preparation,
                Optional.of(new DesiredState("pipeline", PipelineState.RUNNING, "hash")),
                Optional.empty(), false, Optional.of(IoError.DOCUMENT_UNREADABLE), 1));
        var ids = List.of("pipeline");
        when(f.configuration.pipelineDisplayHeadersBeforeCache(eq(ids), any(CacheBusinessScope.class)))
                .thenAnswer(call -> Map.of("pipeline", header.get()));
        var memory = new InMemoryStorePort();
        memory.artifacts().save(new PipelineResource("pipeline", null, List.of(), null, null, null, null, null));
        var artifacts = new ArtifactQueryService(memory.artifacts());
        var catalog = new PipelineCatalogService(artifacts, new PipelineDraftService(mock(PipelineDraftStore.class)),
                new PipelineObservationQueryService(artifacts, f.port.observations()), f.port);
        assertThat(catalog.find("pipeline").orElseThrow().status().displayState())
                .isEqualTo(PipelineCatalogItem.UiState.FAILED);

        header.set(new MongoConfigurationDomain.PipelineDisplayHeader(f.mapping.get(), preparation,
                Optional.of(new DesiredState("pipeline", PipelineState.STOPPED, "hash", purge)),
                Optional.empty(), false, Optional.empty(), 2));
        var detail = catalog.find("pipeline").orElseThrow();
        assertThat(detail.status().displayState()).isEqualTo(purge
                ? PipelineCatalogItem.UiState.STOPPING : PipelineCatalogItem.UiState.NOT_STARTED);
        assertThat(detail.status().state()).isEqualTo(PipelineCatalogItem.DisplayState.NEW);
        assertThat(detail.status().stopState()).isEqualTo(purge ? PipelineCatalogItem.StopState.CLEARING : null);
        assertThat(detail.status().observedState()).isNull();
        assertThat(detail.status().failure()).isNull();
        assertThat(catalog.list()).containsExactly(detail);
        verifyNoInteractions(f.cache);
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void aPurgeInProgressRemainsStoppingWithoutReusingItsRetiredObservation(boolean recoveredCache) {
        var f = new Fixture();
        if (recoveredCache) when(f.recoveries.read("pipeline")).thenReturn(Optional.of(
                new PipelineCacheRecovery(UUID.randomUUID().toString(), null, f.scope)));
        f.mapping.set(new PipelineStateMapping("pipeline", 1, PipelineStateMapping.Phase.REBUILDING, "purge"));
        var artifacts = mock(ArtifactStore.class);
        when(artifacts.get("pipeline")).thenReturn(Optional.of(new PipelineResource("pipeline", null, List.of(), null, null, null, null, null)));
        when(artifacts.readableInventory("pipeline", "pipeline")).thenCallRealMethod();
        var query = new ArtifactQueryService(artifacts);
        var drafts = mock(PipelineDraftService.class);
        when(drafts.find("pipeline")).thenReturn(Optional.empty());
        var desired = mock(DesiredStore.class);
        when(desired.read("pipeline")).thenReturn(Optional.of(new DesiredState("pipeline", PipelineState.STOPPED, "hash", true)));
        var catalog = new PipelineCatalogService(query, drafts, desired,
                new PipelineObservationQueryService(query, f.port.observations()), f.port::pipelineRecoveryRequired);

        var status = catalog.find("pipeline").orElseThrow().status();
        assertThat(status.state()).isEqualTo(PipelineCatalogItem.DisplayState.STOPPING);
        assertThat(status.observedState()).isNull();
        verifyNoInteractions(f.cache);
        assertThatThrownBy(() -> f.port.state().read("pipeline")).isInstanceOf(TapstateException.class);
    }

    @ParameterizedTest @EnumSource(value = PipelineStateMapping.Phase.class, names = {"REBUILDING", "RETIRING", "RETIRED"})
    void nonActiveHistoryNeverOpensTheCache(PipelineStateMapping.Phase phase) {
        var f = new Fixture();
        f.mapping.set(new PipelineStateMapping("pipeline", 1, phase, "transition"));
        var view = f.history();
        assertThat(view.status()).isEqualTo(PipelineNodeHistoryQuery.Status.UNAVAILABLE);
        assertThat(view.points()).isEmpty();
        verifyNoInteractions(f.cache);
    }

    @Test void absentHistoryPreparationCannotEstablishAnEmptyWindow() {
        var f = new Fixture();
        when(f.preparations.read("pipeline")).thenReturn(Optional.empty()).thenAnswer(call -> {
            f.mapping.set(new PipelineStateMapping("pipeline", 1, PipelineStateMapping.Phase.RETIRING, "delete"));
            return Optional.empty();
        });
        assertThat(f.history().status()).isEqualTo(PipelineNodeHistoryQuery.Status.UNAVAILABLE);
        assertThat(f.history().status()).isEqualTo(PipelineNodeHistoryQuery.Status.UNAVAILABLE);
        verifyNoInteractions(f.cache);
    }

    @Test void anIssuedPreparationCannotOpenHistoryBeforeFirstCheckpoint() {
        var f = new Fixture();
        var prepared = f.preparations.read("pipeline").orElseThrow();
        when(f.preparations.read("pipeline")).thenReturn(Optional.of(new PipelinePreparation("pipeline", 1,
                PipelinePreparation.Phase.ISSUED, f.scope, prepared.preparationId(), prepared.issuerNode())));
        when(f.cache.pipelineNodeMetrics(eq(f.scope), isNull(), any())).thenThrow(ThreeLayerStorePort.refused());
        assertThat(f.history().status()).isEqualTo(PipelineNodeHistoryQuery.Status.NO_RETAINED_SAMPLES);
        verifyNoInteractions(f.cache);
    }

    @ParameterizedTest @EnumSource(value = PipelinePreparation.Phase.class, names = {"ISSUED", "COMPLETE"})
    void boundPreparationCannotOpenHistoryForAnotherCache(PipelinePreparation.Phase phase) {
        var f = new Fixture();
        var prepared = f.preparations.read("pipeline").orElseThrow();
        var oldScope = new PipelineIntentScope("cluster", 1, "previous", "pipeline", 1);
        when(f.preparations.read("pipeline")).thenReturn(Optional.of(new PipelinePreparation("pipeline", 1,
                phase, oldScope, prepared.preparationId(), prepared.issuerNode())));
        when(f.cache.pipelineNodeMetrics(eq(f.scope), isNull(), any())).thenThrow(ThreeLayerStorePort.refused());
        assertThat(f.history().status()).isEqualTo(PipelineNodeHistoryQuery.Status.UNAVAILABLE);
        verifyNoInteractions(f.cache);
    }

    @Test void historyIsUnavailableWhenTheMappingDisappearsBeforeOrDuringSelection() {
        var f = new Fixture();
        var history = mock(MongoCacheNodeMetricsStore.class);
        when(f.cache.pipelineNodeMetrics(eq(f.scope), isNull(), any())).thenReturn(history);
        when(history.select(any(), any(), isNull(), anyList(), anyInt(), any())).thenAnswer(call -> {
            f.mapping.set(null);
            return new MongoCacheNodeMetricsStore.Selection(List.of(), null, List.of(), true);
        });
        assertThat(f.history().status()).isEqualTo(PipelineNodeHistoryQuery.Status.UNAVAILABLE);
        assertThat(f.history().status()).isEqualTo(PipelineNodeHistoryQuery.Status.UNAVAILABLE);
        verify(f.cache, only()).pipelineNodeMetrics(eq(f.scope), isNull(), any());
    }

    @ParameterizedTest @EnumSource(value = IoError.class, names = {"CACHE_BUSINESS_FENCED", "CACHE_AUTH_FENCED"})
    void historyLeavesCacheFencesIntactEvenDuringReplacement(IoError code) {
        var f = new Fixture();
        var history = mock(MongoCacheNodeMetricsStore.class);
        when(f.cache.pipelineNodeMetrics(eq(f.scope), isNull(), any())).thenReturn(history);
        var fence = new TapstateException(code, Map.of(), null);
        when(history.select(any(), any(), isNull(), anyList(), anyInt(), any())).thenAnswer(call -> {
            f.mapping.set(new PipelineStateMapping("pipeline", 2, PipelineStateMapping.Phase.ACTIVE, null));
            throw fence;
        });
        assertThatThrownBy(f::storedHistory).isSameAs(fence);
        verify(f.mappings, only()).read("pipeline");
    }

    @Test void aStoppedStorageRuntimeCannotServeHistory() {
        var f = new Fixture();
        doThrow(StorageRuntime.unavailable()).when(f.bound).requireBusiness();
        assertThat(f.history().status()).isEqualTo(PipelineNodeHistoryQuery.Status.UNAVAILABLE);
        verifyNoInteractions(f.cache, f.mappings);
    }

    @Test void unexpectedRecheckErrorsKeepTheWorkloadFence() {
        var f = new Fixture();
        var history = mock(MongoCacheNodeMetricsStore.class);
        when(f.cache.pipelineNodeMetrics(eq(f.scope), isNull(), any())).thenReturn(history);
        var refusal = ThreeLayerStorePort.refused();
        var recheck = new IllegalStateException("mapping reader closed");
        when(history.select(any(), any(), isNull(), anyList(), anyInt(), any())).thenAnswer(call -> {
            when(f.mappings.read("pipeline")).thenThrow(recheck);
            throw refusal;
        });
        assertThatThrownBy(f::history).isSameAs(recheck).hasSuppressedException(refusal);
    }

    @Test void aClaimedHistoryReadKeepsItsScopeDuringRebuild() {
        var f = new Fixture();
        var pass = mock(PipelineConvergencePass.class);
        when(pass.scope()).thenReturn(f.scope);
        var claimed = f.port.forPass(pass);
        f.mapping.set(new PipelineStateMapping("pipeline", 1, PipelineStateMapping.Phase.REBUILDING, "purge"));
        var history = mock(MongoCacheNodeMetricsStore.class);
        when(f.cache.pipelineNodeMetrics(eq(f.scope), isNull(), any())).thenReturn(history);
        var result = new MongoCacheNodeMetricsStore.Selection(List.of(), null, List.of(), true);
        var from = Instant.EPOCH.minusSeconds(60);
        var allowance = java.time.Duration.ofSeconds(3);
        when(history.select(from, Instant.EPOCH, null, List.of(), 32, allowance)).thenReturn(result);
        assertThat(claimed.selectNodeHistory("pipeline", from, Instant.EPOCH, null, List.of(), 32, allowance))
                .containsSame(result);
        verifyNoInteractions(f.mappings);
    }

    @Test void stableHistorySkipsUnassignedCacheAndPreservesPreparedSelectionMetadata() {
        var f = new Fixture();
        var prepared = f.preparations.read("pipeline");
        when(f.preparations.read("pipeline")).thenReturn(Optional.of(new PipelinePreparation("pipeline", 1,
                PipelinePreparation.Phase.UNASSIGNED, null, null, null)));
        assertThat(f.history().status()).isEqualTo(PipelineNodeHistoryQuery.Status.NO_RETAINED_SAMPLES);
        verifyNoInteractions(f.cache);

        when(f.preparations.read("pipeline")).thenReturn(prepared);
        var history = mock(MongoCacheNodeMetricsStore.class);
        when(f.cache.pipelineNodeMetrics(eq(f.scope), isNull(), any())).thenReturn(history);
        when(history.select(any(), any(), isNull(), anyList(), anyInt(), any()))
                .thenReturn(new MongoCacheNodeMetricsStore.Selection(List.of(), null, List.of(), true));
        var view = f.history();
        assertThat(view.status()).isEqualTo(PipelineNodeHistoryQuery.Status.NO_RETAINED_SAMPLES);
        assertThat(view.truncated()).isTrue();
        verify(f.cache, only()).pipelineNodeMetrics(eq(f.scope), isNull(), any());
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void historyDiscardsResultsAndFencesOnlyWhenItsGenerationChanges(boolean fenced) {
        var f = new Fixture();
        var history = mock(MongoCacheNodeMetricsStore.class);
        when(f.cache.pipelineNodeMetrics(eq(f.scope), isNull(), any())).thenReturn(history);
        var refusal = ThreeLayerStorePort.refused();
        var replacement = new PipelineStateMapping("pipeline", 2, PipelineStateMapping.Phase.ACTIVE, null);
        when(history.select(any(), any(), isNull(), anyList(), anyInt(), any())).thenAnswer(call -> {
            f.mapping.set(replacement);
            if (fenced) throw refusal;
            return new MongoCacheNodeMetricsStore.Selection(List.of(), null, List.of(), false);
        });

        var view = f.history();
        assertThat(view.status()).isEqualTo(PipelineNodeHistoryQuery.Status.UNAVAILABLE);
        assertThat(view.points()).isEmpty();
        verify(f.cache, only()).pipelineNodeMetrics(eq(f.scope), isNull(), any());
    }

    @Test void aStableWorkloadFenceIsPreservedByTheStoreAndUnavailableForDisplay() {
        var f = new Fixture();
        var history = mock(MongoCacheNodeMetricsStore.class);
        when(f.cache.pipelineNodeMetrics(eq(f.scope), isNull(), any())).thenReturn(history);
        var refusal = ThreeLayerStorePort.refused();
        when(history.select(any(), any(), isNull(), anyList(), anyInt(), any())).thenThrow(refusal);
        assertThatThrownBy(f::storedHistory).isSameAs(refusal);
        assertThat(f.history().status()).isEqualTo(PipelineNodeHistoryQuery.Status.UNAVAILABLE);
    }

    @ParameterizedTest @EnumSource(value = IoError.class, names = {"DOCUMENT_UNREADABLE", "STORE_UNAVAILABLE"})
    void failedHistoryRecheckReportsTheStorageFailureWithTheOriginalFence(IoError code) {
        var f = new Fixture();
        var history = mock(MongoCacheNodeMetricsStore.class);
        when(f.cache.pipelineNodeMetrics(eq(f.scope), isNull(), any())).thenReturn(history);
        var refusal = ThreeLayerStorePort.refused();
        var recheck = new TapstateException(code, Map.of(), null);
        when(history.select(any(), any(), isNull(), anyList(), anyInt(), any())).thenAnswer(call -> {
            when(f.mappings.read("pipeline")).thenThrow(recheck);
            throw refusal;
        });
        assertThatThrownBy(f::storedHistory)
                .isSameAs(recheck).hasSuppressedException(refusal);
        doReturn(Optional.of(f.mapping.get())).when(f.mappings).read("pipeline");
        assertThat(f.history().status()).isEqualTo(PipelineNodeHistoryQuery.Status.UNAVAILABLE);
    }

    @Test void explainUsesTheActiveCheckpointToDistinguishClosingFromStopped() {
        var f = new Fixture();
        var states = f.stopCheckpoints();
        when(states.read("pipeline")).thenReturn(Optional.of(
                CheckpointDoc.initial("pipeline", StateJson.of(PipelineState.RUNNING), Instant.EPOCH)));
        assertThat(f.explain().pending().reason()).isEqualTo(PipelineExplanation.PendingReason.STOP_PENDING);

        when(states.read("pipeline")).thenReturn(Optional.of(
                CheckpointDoc.initial("pipeline", StateJson.of(PipelineState.STOPPED), Instant.EPOCH)));
        assertThat(f.explain().pending()).isNull();
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void explainKeepsTheDiagnosisWhenItsOriginalGenerationIsNoLongerActive(boolean alreadyReplaced) {
        var f = new Fixture();
        var intent = f.stopIntent();
        var intents = f.intents();
        var before = f.explain();
        when(intents.load("pipeline")).thenAnswer(call -> {
            f.mapping.set(alreadyReplaced
                    ? new PipelineStateMapping("pipeline", 2, PipelineStateMapping.Phase.ACTIVE, null)
                    : new PipelineStateMapping("pipeline", 1, PipelineStateMapping.Phase.REBUILDING, "clear"));
            return Optional.of(intent);
        });

        var during = f.explain();
        assertThat(during.state()).isEqualTo(PipelineState.RUNNING);
        assertThat(during.kind()).isEqualTo(before.kind());
        assertThat(during.pending()).isNull();
        verify(f.cache, never()).pipelineStates(any(PipelineIntentScope.class));
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void explainDiscardsOnlyAFenceProvenToComeFromAChangedGeneration(boolean replaced) {
        var f = new Fixture();
        var states = f.stopCheckpoints();
        var fenced = new TapstateException(IoError.CACHE_BUSINESS_FENCED, Map.of(), null);
        when(states.read("pipeline")).thenAnswer(call -> {
            if (replaced) f.mapping.set(new PipelineStateMapping("pipeline", 2, PipelineStateMapping.Phase.ACTIVE, null));
            throw fenced;
        });

        if (replaced) {
            assertThat(f.explain().pending()).isNull();
        } else {
            assertThatThrownBy(f::explain).isSameAs(fenced);
        }
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void explainDiscardsASuccessfulStopCheckpointReadAfterTheOriginalMappingChanges(boolean replaced) {
        var f = new Fixture();
        var states = f.stopCheckpoints();
        var running = CheckpointDoc.initial("pipeline", StateJson.of(PipelineState.RUNNING), Instant.EPOCH);
        when(states.read("pipeline")).thenReturn(Optional.of(running));
        var before = f.explain();
        assertThat(before.pending().reason()).isEqualTo(PipelineExplanation.PendingReason.STOP_PENDING);
        when(states.read("pipeline")).thenAnswer(call -> {
            f.mapping.set(replaced
                    ? new PipelineStateMapping("pipeline", 2, PipelineStateMapping.Phase.ACTIVE, null)
                    : new PipelineStateMapping("pipeline", 1, PipelineStateMapping.Phase.REBUILDING, "clear"));
            return Optional.of(running);
        });

        var after = f.explain();
        assertThat(after.state()).isEqualTo(before.state());
        assertThat(after.kind()).isEqualTo(before.kind());
        assertThat(after.pending()).isNull();
    }

    @Test void explainPropagatesAnUnrelatedCheckpointReadFailureEvenDuringRebuild() {
        var f = new Fixture();
        var states = f.stopCheckpoints();
        var unavailable = StorageRuntime.unavailable();
        when(states.read("pipeline")).thenAnswer(call -> {
            f.mapping.set(new PipelineStateMapping("pipeline", 1, PipelineStateMapping.Phase.REBUILDING, "clear"));
            throw unavailable;
        });

        assertThatThrownBy(f::explain).isSameAs(unavailable);
    }

    @Test void retirementAllowsDisplayReadsWithoutOpeningTheFencedCacheGeneration() {
        var f = new Fixture();
        f.mapping.set(new PipelineStateMapping("pipeline", 1, PipelineStateMapping.Phase.RETIRING, "delete"));

        assertThat(f.port.pipelineRecoveryRequired("pipeline")).isFalse();
        assertThat(f.port.observations().read("pipeline")).isEmpty();
        assertThatThrownBy(() -> f.port.scope("pipeline")).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
        verifyNoInteractions(f.cache, f.recoveries, f.preparations);
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void retiringPipelineProjectsStoppedStatusForResumeWithoutOpeningCache(boolean previouslyPrepared) {
        var f = new Fixture();
        var retiringMapping = new PipelineStateMapping("pipeline", 1, PipelineStateMapping.Phase.RETIRING, "delete-op");
        f.mapping.set(retiringMapping);
        var node = new WorkloadClaimFence(
                new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node-1"),
                new WorkloadOwner("node-1", "boot-1"), 1, 0, 1);
        var preparation = previouslyPrepared
                ? new PipelinePreparation("pipeline", 1, PipelinePreparation.Phase.COMPLETE, f.scope, UUID.randomUUID().toString(), node)
                : new PipelinePreparation("pipeline", 1, PipelinePreparation.Phase.UNASSIGNED, null, null, null);
        var desired = new DesiredState("pipeline", PipelineState.STOPPED, "hash", false);
        var retiringHeader = new MongoConfigurationDomain.PipelineDisplayHeader(retiringMapping, preparation,
                Optional.of(desired), Optional.empty(), false);
        var ids = List.of("pipeline");
        when(f.configuration.pipelineDisplayHeadersBeforeCache(eq(ids), any(CacheBusinessScope.class)))
                .thenReturn(Map.of("pipeline", retiringHeader));
        when(f.configuration.pipelineDisplayHeaders(ids, false))
                .thenReturn(Map.of("pipeline", retiringHeader));
        var memory = new InMemoryStorePort();
        memory.artifacts().save(new PipelineResource("pipeline", null, List.of(), null, null, null, null, null));
        var artifacts = new ArtifactQueryService(memory.artifacts());
        var observations = new PipelineObservationQueryService(artifacts, f.port.observations());
        var catalog = new PipelineCatalogService(artifacts, new PipelineDraftService(mock(PipelineDraftStore.class)),
                observations, f.port);

        var detail = catalog.find("pipeline").orElseThrow();
        assertThat(detail.status().state()).isEqualTo(PipelineCatalogItem.DisplayState.STOPPED);
        assertThat(detail.status().displayState()).isEqualTo(PipelineCatalogItem.UiState.STOPPED);
        assertThat(detail.status().desiredState()).isEqualTo(PipelineState.STOPPED);
        assertThat(detail.status().observedState()).isNull();
        assertThat(detail.status().stopState()).isNull();
        assertThat(detail.status().failure()).isNull();
        assertThat(catalog.list()).containsExactly(detail);
        assertThat(observations.findStatusWithPlan(detail)).isEmpty();
        assertThat(f.port.observations().readAll(ids)).isEmpty();
        verifyNoInteractions(f.cache);
    }

    @Test void mixedCatalogPageProjectsRetiringAsStoppedWithoutReadingItsCacheScope() {
        var f = new Fixture();
        var node = new WorkloadClaimFence(
                new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node-1"),
                new WorkloadOwner("node-1", "boot-1"), 1, 0, 1);
        var activeScope = new PipelineIntentScope("cluster", 1, "cache", "active", 1);
        var retiringScope = new PipelineIntentScope("cluster", 1, "cache", "retiring", 1);
        var activeMapping = new PipelineStateMapping("active", 1, PipelineStateMapping.Phase.ACTIVE, null);
        var retiringMapping = new PipelineStateMapping("retiring", 1, PipelineStateMapping.Phase.RETIRING, "delete-op");
        var activePrep = new PipelinePreparation("active", 1, PipelinePreparation.Phase.COMPLETE,
                activeScope, UUID.randomUUID().toString(), node);
        var retiringPrep = new PipelinePreparation("retiring", 1, PipelinePreparation.Phase.COMPLETE,
                retiringScope, UUID.randomUUID().toString(), node);
        var page = List.of("active", "retiring");
        var before = Map.of(
                "active", new MongoConfigurationDomain.PipelineDisplayHeader(activeMapping, activePrep,
                        Optional.empty(), Optional.empty(), false),
                "retiring", new MongoConfigurationDomain.PipelineDisplayHeader(retiringMapping, retiringPrep,
                        Optional.empty(), Optional.empty(), false));
        var after = Map.of(
                "active", new MongoConfigurationDomain.PipelineDisplayHeader(activeMapping, activePrep,
                        Optional.of(new DesiredState("active", PipelineState.RUNNING, "hash")), Optional.empty(), false),
                "retiring", new MongoConfigurationDomain.PipelineDisplayHeader(retiringMapping, retiringPrep,
                        Optional.of(new DesiredState("retiring", PipelineState.STOPPED, "hash")), Optional.empty(), false));
        when(f.configuration.pipelineDisplayHeadersBeforeCache(eq(page), any(CacheBusinessScope.class))).thenReturn(before);
        when(f.configuration.pipelineDisplayHeadersAfterCache(page, List.of("active"), before)).thenReturn(after);
        var activeObserved = new Observation("active", PipelineState.RUNNING, Map.of(), Map.of(), Map.of(), null, Instant.EPOCH);
        when(f.cache.pipelineObservationBatch(eq(List.of(activeScope)), any(), eq(true))).thenReturn(Map.of(
                "active", new MongoCacheDomain.PipelineObservationReading(Optional.of(activeObserved), false, PipelineState.RUNNING)));

        var memory = new InMemoryStorePort();
        memory.artifacts().save(new PipelineResource("active", null, List.of(), null, null, null, null, null));
        memory.artifacts().save(new PipelineResource("retiring", null, List.of(), null, null, null, null, null));
        var artifacts = new ArtifactQueryService(memory.artifacts());
        var catalog = new PipelineCatalogService(artifacts, new PipelineDraftService(mock(PipelineDraftStore.class)),
                new PipelineObservationQueryService(artifacts, f.port.observations()), f.port);

        var items = catalog.list();
        var byId = items.stream().collect(java.util.stream.Collectors.toMap(PipelineCatalogItem::id, item -> item));
        assertThat(byId.get("active").status().displayState()).isEqualTo(PipelineCatalogItem.UiState.RUNNING);
        assertThat(byId.get("retiring").status().state()).isEqualTo(PipelineCatalogItem.DisplayState.STOPPED);
        assertThat(byId.get("retiring").status().displayState()).isEqualTo(PipelineCatalogItem.UiState.STOPPED);
        assertThat(byId.get("retiring").status().stopState()).isNull();
        assertThat(byId.get("retiring").status().observedState()).isNull();
        verify(f.cache).pipelineObservationBatch(eq(List.of(activeScope)), any(), eq(true));
        verifyNoMoreInteractions(f.cache);
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void anAbsentPipelineReportsUnknownWithoutOpeningRetainedCacheState(boolean retired) {
        var f = new Fixture();
        f.mapping.set(retired ? new PipelineStateMapping("pipeline", 1, PipelineStateMapping.Phase.RETIRED, "delete") : null);
        when(f.artifacts.get("pipeline")).thenReturn(Optional.empty());
        var query = new PipelineObservationQueryService(new ArtifactQueryService(f.artifacts), f.port.observations());
        assertThatThrownBy(() -> query.status("pipeline")).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(LifecycleError.UNKNOWN_PIPELINE));
        verifyNoInteractions(f.cache);
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void anExistingPipelineWithMissingOrRetiredMappingStillRefuses(boolean retired) {
        var f = new Fixture();
        f.mapping.set(retired ? new PipelineStateMapping("pipeline", 1, PipelineStateMapping.Phase.RETIRED, "delete") : null);
        assertThatThrownBy(() -> f.port.observations().read("pipeline")).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
        verifyNoInteractions(f.cache);
    }

    @Test void anUnavailableConfigurationCannotProveAnUnknownPipeline() {
        var f = new Fixture(); f.mapping.set(null);
        var failure = StorageRuntime.unavailable();
        when(f.artifacts.get("pipeline")).thenThrow(failure);
        assertThatThrownBy(() -> f.port.observations().read("pipeline")).isSameAs(failure);
        verifyNoInteractions(f.cache);
    }

    @Test void aCoherentOriginalGenerationStillReturnsItsObservedState() {
        var f = new Fixture();
        assertThat(f.port.observations().read("pipeline")).contains(f.observed);
        verify(f.cache).pipelineObservations(f.scope);
    }

    @Test void aSnapshotReadChecksForClearingStartAdmissionAfterReadingCache() {
        var f = new Fixture();
        var stopped = new DesiredState("pipeline", PipelineState.STOPPED, "hash", true);
        var clearing = new DesiredState("pipeline", PipelineState.RUNNING, "hash", true, "hash", true, 1L);
        var latest = new AtomicReference<>(new PipelineIntentSnapshot(f.scope, 2, stopped));
        when(f.configuration.loadSnapshotIntent("pipeline")).thenAnswer(call -> Optional.of(latest.get()));
        var tables = Map.of("orders", new TableSnapshot(3, 3L, 100, true));
        var previous = new Observation("pipeline", PipelineState.RUNNING, Map.of(), tables, Map.of(), null, Instant.EPOCH);
        when(f.observations.read("pipeline")).thenReturn(Optional.of(previous));
        var query = new PipelineObservationQueryService(new ArtifactQueryService(f.artifacts), f.port.observations(),
                ExecutionPlans.NONE, List::of, PipelineStatusDiagnostics.NONE, java.time.Clock.systemUTC(), f.port::readSnapshot);

        assertThat(query.snapshot("pipeline").snapshot()).isEqualTo(tables);
        when(f.observations.read("pipeline")).thenAnswer(call -> {
            latest.set(new PipelineIntentSnapshot(f.scope, 3, clearing));
            return Optional.of(previous);
        });

        assertThat(query.snapshot("pipeline").snapshot()).isEmpty();
        assertThat(query.publishedSnapshot("pipeline").snapshot()).isEqualTo(tables);
    }

    @Test void aPublishedSnapshotKeepsItsTableMapWhenTheIntentCannotBeRead() {
        var f = new Fixture();
        var tables = Map.of("orders", new TableSnapshot(3, 3L, 100, true));
        var load = new InitialLoad("execution", Instant.EPOCH, "snapshot_only", Map.of());
        var previous = new Observation("pipeline", PipelineState.RUNNING, Map.of(), tables, Map.of(), null,
                Instant.EPOCH, List.of(), load);
        when(f.observations.read("pipeline")).thenReturn(Optional.of(previous));
        var failure = StorageRuntime.unavailable();
        when(f.configuration.loadSnapshotIntent("pipeline")).thenThrow(failure);

        var compatible = f.port.readSnapshot("pipeline", false).orElseThrow();
        assertThat(compatible.observation().snapshot()).isEqualTo(tables);
        assertThat(compatible.current()).isFalse();
        assertThatThrownBy(() -> f.port.readSnapshot("pipeline", true)).isSameAs(failure);
    }

    @ParameterizedTest
    @EnumSource(value = IoError.class, names = {"DOCUMENT_UNREADABLE", "PIPELINE_STATE_REBUILD_REQUIRED"})
    void aRecordedStartFailureUsesOnlyItsKnownPipelineIdentity(IoError code) {
        var f = new Fixture();
        var pending = new PipelinePreparation("pipeline", 1,
                PipelinePreparation.Phase.UNASSIGNED, null, null, null);
        var header = new MongoConfigurationDomain.PipelineDisplayHeader(f.mapping.get(), pending,
                Optional.empty(), Optional.empty(), false, Optional.of(code), 1);
        when(f.configuration.pipelineDisplayHeaders(List.of("pipeline"), false))
                .thenReturn(Map.of("pipeline", header));
        var observation = f.port.observations().readAll(List.of("pipeline")).get("pipeline");
        assertThat(observation.state()).isEqualTo(PipelineState.FAILED);
        assertThat(observation.failure().code()).isEqualTo(code.code());
        assertThat(observation.failure().params()).isEqualTo(code == IoError.PIPELINE_STATE_REBUILD_REQUIRED
                ? Map.of("pipeline", "pipeline") : Map.of());
        assertThat(observation.failure().diagnostic()).isEmpty();
        verifyNoInteractions(f.cache);
    }

    @Test void aRecordedStartFailureProjectsTheStoredDocumentAndField() {
        var f = new Fixture();
        var pending = new PipelinePreparation("pipeline", 1, PipelinePreparation.Phase.UNASSIGNED, null, null, null);
        var params = Map.of("id", "doc-42", "field", "revision");
        var header = new MongoConfigurationDomain.PipelineDisplayHeader(f.mapping.get(), pending,
                Optional.empty(), Optional.empty(), false, Optional.of(IoError.DOCUMENT_UNREADABLE), 1, params, false);
        var ids = List.of("pipeline");
        when(f.configuration.pipelineDisplayHeadersBeforeCache(eq(ids), any(CacheBusinessScope.class)))
                .thenReturn(Map.of("pipeline", header));

        var failure = f.port.pipelineCatalogStates(ids).get("pipeline").observation().orElseThrow().failure();
        assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE.code());
        assertThat(failure.params()).isEqualTo(params);
        verifyNoInteractions(f.cache);
    }

    @Test void aBatchCannotPublishAnObservationAfterItsConfigurationFenceChanges() {
        var f = new Fixture();
        var header = new MongoConfigurationDomain.PipelineDisplayHeader(f.mapping.get(),
                f.preparations.read("pipeline").orElseThrow(), Optional.empty(), Optional.empty(), false);
        var ids = List.of("pipeline");
        when(f.configuration.pipelineDisplayHeaders(ids, false))
                .thenReturn(Map.of("pipeline", header), Map.of());
        when(f.cache.pipelineObservationBatch(eq(List.of(f.scope)), any(), eq(false))).thenAnswer(call -> {
            f.mapping.set(new PipelineStateMapping("pipeline", 1, PipelineStateMapping.Phase.REBUILDING, "purge"));
            return Map.of("pipeline", new MongoCacheDomain.PipelineObservationReading(Optional.of(f.observed), false));
        });

        assertThat(f.port.observations().readAll(ids)).isEmpty();
        verify(f.cache, never()).pipelineObservations(any());
    }

    @Test void aCoherentBatchKeepsTheObservedStateAndDoesNotRereadEachPipeline() {
        var f = new Fixture();
        var header = new MongoConfigurationDomain.PipelineDisplayHeader(f.mapping.get(),
                f.preparations.read("pipeline").orElseThrow(), Optional.empty(), Optional.empty(), false);
        var ids = List.of("pipeline");
        when(f.configuration.pipelineDisplayHeaders(ids, false)).thenReturn(Map.of("pipeline", header));
        when(f.cache.pipelineObservationBatch(eq(List.of(f.scope)), any(), eq(false)))
                .thenReturn(Map.of("pipeline", new MongoCacheDomain.PipelineObservationReading(Optional.of(f.observed), false)));

        assertThat(f.port.observations().readAll(ids)).containsEntry("pipeline", f.observed);
        verify(f.cache, never()).pipelineObservations(any());
    }

    @Test void aClearingStopAcceptedDuringTheCacheReadSupersedesTheOldReceipt() {
        var f = new Fixture();
        var ids = List.of("pipeline");
        var preparation = f.preparations.read("pipeline").orElseThrow();
        var completed = new MongoConfigurationDomain.PipelineDisplayHeader(f.mapping.get(), preparation,
                Optional.of(new DesiredState("pipeline", PipelineState.STOPPED, "hash", false)),
                Optional.empty(), false, Optional.empty(), 1, Map.of(), true);
        var clearing = new MongoConfigurationDomain.PipelineDisplayHeader(f.mapping.get(), preparation,
                Optional.of(new DesiredState("pipeline", PipelineState.STOPPED, "hash", true)),
                Optional.empty(), false, Optional.empty(), 2, Map.of(), false);
        var structure = new MongoConfigurationDomain.PipelineDisplayHeader(
                f.mapping.get(), preparation, Optional.empty(), Optional.empty(), false);
        var before = Map.of("pipeline", structure);
        var intent = new AtomicReference<>(completed);
        when(f.configuration.pipelineDisplayHeadersBeforeCache(eq(ids), any(CacheBusinessScope.class)))
                .thenReturn(before);
        when(f.configuration.pipelineDisplayHeadersAfterCache(ids, ids, before))
                .thenAnswer(call -> Map.of("pipeline", intent.get()));
        var stopped = new Observation("pipeline", PipelineState.STOPPED, Map.of(), Map.of(), Map.of(), null, Instant.EPOCH);
        when(f.cache.pipelineObservationBatch(eq(List.of(f.scope)), any(), eq(true))).thenAnswer(call -> {
            intent.set(clearing);
            return Map.of("pipeline", new MongoCacheDomain.PipelineObservationReading(
                    Optional.of(stopped), false, PipelineState.STOPPED));
        });

        var result = f.port.pipelineCatalogStates(ids).get("pipeline");
        assertThat(result.desired()).isEqualTo(clearing.desired());
        assertThat(result.completedStopClear()).isFalse();
        assertThat(result.observation()).contains(stopped);
        verify(f.configuration).pipelineDisplayHeadersAfterCache(ids, ids, before);
    }

    @Test void aRebuildThatOvertakesAnObservationReadCannotPublishTheOldGeneration() {
        var f = new Fixture();
        when(f.observations.read("pipeline")).thenAnswer(call -> {
            f.mapping.set(new PipelineStateMapping("pipeline", 2, PipelineStateMapping.Phase.ACTIVE, null));
            return Optional.of(f.observed);
        });
        assertThat(f.port.observations().read("pipeline")).isEmpty();
        verify(f.cache).pipelineObservations(f.scope);
        verifyNoMoreInteractions(f.cache);
    }

    @ParameterizedTest @EnumSource(value = IoError.class, names = {"WORKLOAD_CLAIM_FENCED", "CACHE_BUSINESS_FENCED"})
    void anOldCacheFenceDuringTheKnownRebuildIsAnUnobservedTransition(IoError code) {
        var f = new Fixture();
        when(f.observations.read("pipeline")).thenAnswer(call -> {
            f.mapping.set(new PipelineStateMapping("pipeline", 1, PipelineStateMapping.Phase.REBUILDING, "purge"));
            throw new TapstateException(code, Map.of(), null);
        });
        assertThat(f.port.observations().read("pipeline")).isEmpty();
    }

    @ParameterizedTest @EnumSource(value = IoError.class, names = {"WORKLOAD_CLAIM_FENCED", "CACHE_BUSINESS_FENCED"})
    void anUnchangedScopeDoesNotHideAFenceFailure(IoError code) {
        var f = new Fixture();
        var failure = new TapstateException(code, Map.of(), null);
        when(f.observations.read("pipeline")).thenThrow(failure);
        assertThatThrownBy(() -> f.port.observations().read("pipeline")).isSameAs(failure);
    }

    @ParameterizedTest @EnumSource(value = IoError.class, names = {"WORKLOAD_CLAIM_FENCED", "CACHE_BUSINESS_FENCED"})
    void aFailedObservationRecheckStillReportsTheStorageFailure(IoError code) {
        var f = new Fixture();
        var recheck = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of(), null);
        var fence = new TapstateException(code, Map.of(), null);
        when(f.observations.read("pipeline")).thenAnswer(call -> {
            when(f.mappings.read("pipeline")).thenThrow(recheck);
            throw fence;
        });
        assertThatThrownBy(() -> f.port.observations().read("pipeline")).isSameAs(recheck).hasSuppressedException(fence);
    }

    @Test void aDependencyFailureIsNotAnEmptyObservationEvenDuringRebuild() {
        var f = new Fixture();
        var failure = StorageRuntime.unavailable();
        when(f.observations.read("pipeline")).thenAnswer(call -> {
            f.mapping.set(new PipelineStateMapping("pipeline", 1, PipelineStateMapping.Phase.REBUILDING, "purge"));
            throw failure;
        });
        assertThatThrownBy(() -> f.port.observations().read("pipeline")).isSameAs(failure);
    }

    @Test void anIncompleteConfirmedCacheRecoveryStillAppearsAsRequired() {
        var f = new Fixture();
        when(f.recoveries.read("pipeline")).thenReturn(Optional.of(new PipelineCacheRecovery(UUID.randomUUID().toString(), null, f.scope)));
        when(f.preparations.read("pipeline")).thenReturn(Optional.of(new PipelinePreparation("pipeline", 1,
                PipelinePreparation.Phase.UNASSIGNED, null, null, null)));
        assertThat(f.port.pipelineRecoveryRequired("pipeline")).isTrue();
    }

    @Test void aChangedSummaryCannotBeAdoptedByAReadThatCapturedTheOldGeneration() {
        var f = new Fixture();
        var next = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 2);
        var summary = new PipelineCacheRecovery(UUID.randomUUID().toString(), null, next);
        when(f.recoveries.read("pipeline")).thenAnswer(call -> {
            f.mapping.set(new PipelineStateMapping("pipeline", 2, PipelineStateMapping.Phase.ACTIVE, null));
            return Optional.of(summary);
        });
        assertThat(f.port.pipelineRecoveryRequired("pipeline")).isFalse();
        verifyNoInteractions(f.cache, f.preparations);
    }

    @Test void aWrongSummaryWithoutAConcurrentChangeStillRefusesTheRead() {
        var f = new Fixture();
        var next = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 2);
        when(f.recoveries.read("pipeline")).thenReturn(Optional.of(new PipelineCacheRecovery(UUID.randomUUID().toString(), null, next)));
        assertThatThrownBy(() -> f.port.pipelineRecoveryRequired("pipeline")).isInstanceOf(TapstateException.class);
    }

    private static final class Fixture {
        final MongoConfigurationDomain configuration = mock(MongoConfigurationDomain.class);
        final MongoCacheDomain cache = mock(MongoCacheDomain.class);
        final StorageRuntime.Bound bound = mock(StorageRuntime.Bound.class);
        final PipelineStateMappings mappings = mock(PipelineStateMappings.class);
        final ArtifactStore artifacts = mock(ArtifactStore.class);
        final PipelineStatePreparations preparations = mock(PipelineStatePreparations.class);
        final CacheRecoveryStore recoveries = mock(CacheRecoveryStore.class);
        final ObservationStore observations = mock(ObservationStore.class);
        final PipelineIntentScope scope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 1);
        final AtomicReference<PipelineStateMapping> mapping = new AtomicReference<>(
                new PipelineStateMapping("pipeline", 1, PipelineStateMapping.Phase.ACTIVE, null));
        final Observation observed = new Observation("pipeline", PipelineState.RUNNING, Map.of(), Map.of(), Map.of(), null, Instant.EPOCH);
        final ThreeLayerStorePort port;
        Optional<MongoCacheNodeMetricsStore.Selection> storedHistory() {
            return port.selectNodeHistory("pipeline", Instant.EPOCH.minusSeconds(60), Instant.EPOCH,
                    null, List.of(), 32, java.time.Duration.ofSeconds(3));
        }

        PipelineNodeHistoryQuery.View history() {
            var query = new NativeNodeHistoryQuery(new ArtifactQueryService(artifacts), port,
                    Clock.fixed(Instant.EPOCH, ZoneOffset.UTC));
            return query.read("pipeline", Instant.EPOCH.minusSeconds(60), Instant.EPOCH, null, List.of());
        }

        PipelineIntentSnapshot stopIntent() {
            return new PipelineIntentSnapshot(scope, 2, new DesiredState("pipeline", PipelineState.STOPPED, "hash", true));
        }

        PipelineIntentStore intents() {
            var intents = mock(PipelineIntentStore.class);
            when(configuration.intents()).thenReturn(intents);
            return intents;
        }

        StateStore stopCheckpoints() {
            var intents = intents();
            when(intents.load("pipeline")).thenReturn(Optional.of(stopIntent()));
            var states = mock(StateStore.class);
            when(cache.pipelineStates(scope)).thenReturn(states);
            return states;
        }

        PipelineExplanation explain() {
            var beans = new org.springframework.beans.factory.support.StaticListableBeanFactory();
            var service = new ControlPlaneConfiguration().pipelineExplainService(new ArtifactQueryService(artifacts),
                    port, Clock.fixed(Instant.EPOCH, ZoneOffset.UTC),
                    beans.getBeanProvider(com.hazelcast.core.HazelcastInstance.class));
            return service.explain("pipeline");
        }

        Fixture() {
            when(configuration.pipelineStates()).thenReturn(mappings);
            when(configuration.artifacts()).thenReturn(artifacts);
            when(artifacts.get("pipeline")).thenReturn(Optional.of(
                    new PipelineResource("pipeline", null, List.of(), null, null, null, null, null)));
            when(configuration.cacheRecoveries()).thenReturn(recoveries);
            when(recoveries.read("pipeline")).thenReturn(Optional.empty());
            when(configuration.preparations()).thenReturn(preparations);
            when(mappings.read("pipeline")).thenAnswer(call -> Optional.ofNullable(mapping.get()));
            when(bound.cache()).thenReturn(cache);
            when(bound.preparation()).thenReturn(new CachePreparation("setup",
                    new CacheAuthScope("cluster", 1, StorageBinding.Mode.OP, "cache", 1)));
            var node = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node"),
                    new WorkloadOwner("node", "boot"), 1, 0, 1);
            when(preparations.read("pipeline")).thenReturn(Optional.of(new PipelinePreparation("pipeline", 1,
                    PipelinePreparation.Phase.COMPLETE, scope, UUID.randomUUID().toString(), node)));
            when(cache.pipelineObservations(scope)).thenReturn(observations);
            when(observations.read("pipeline")).thenReturn(Optional.of(observed));
            port = new ThreeLayerStorePort(configuration, bound, ignored -> {});
        }
    }
}
