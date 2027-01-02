package io.tapstate.app;

import io.tapstate.adapters.mongostore.*;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.*;
import io.tapstate.core.model.*;
import io.tapstate.core.model.canonical.SourceCaptureIdentity;
import io.tapstate.spi.store.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class SharedSrsObservationRoutingTest {
    private static final CacheBusinessScope BUSINESS=new CacheBusinessScope("cluster",1,"cache");
    private final MongoConfigurationDomain configuration=mock(MongoConfigurationDomain.class);
    private final MongoCacheDomain cache=mock(MongoCacheDomain.class);
    private final StorageRuntime.Bound bound=mock(StorageRuntime.Bound.class);
    private final PipelineStateMappings mappings=mock(PipelineStateMappings.class);
    private final CaptureStatePreparations captures=mock(CaptureStatePreparations.class);
    private final SrsConsumerStore consumers=mock(SrsConsumerStore.class);
    private final SrsMetaStore meta=mock(SrsMetaStore.class);
    private final SrsChainStore chains=mock(SrsChainStore.class);
    private final WorkloadClaimStore claims=mock(WorkloadClaimStore.class);
    private final InMemoryStorePort memory=new InMemoryStorePort();
    private final SourceResource source=new SourceResource("input",null,"mongo",Map.of("host","original.invalid"),SourceMode.CDC,
            List.of(TableRef.literal("orders")),new Srs("stable",null,null,null,true),null);
    private final PipelineResource pipeline=new PipelineResource("flow",null,List.of(SourceRef.spec("input",true)),null,null,null,null,null);
    private final SourceModel model=new SourceModel(List.of(new SourceTable("orders",List.of(new SourceField("id","BIGINT")),List.of("id"),List.of())));
    private final String canonical=io.tapstate.core.model.PipelineSourceConfig.chain(pipeline,source),physical="srs-recovery-fixed";
    private final CapturePreparation preparation=new CapturePreparation(BUSINESS,CapturePreparation.Mode.SHARED_SRS,physical,
            SourceCaptureIdentity.sharedCapture(canonical),SourceCaptureIdentity.physical(source.connector(),source.config()),
            UUID.randomUUID().toString(),canonical,UUID.randomUUID().toString());
    private final ThreeLayerStorePort port;
    SharedSrsObservationRoutingTest() {
        memory.artifacts().saveAll(List.of(source,pipeline));memory.schemas().save(new DiscoveredSourceModel("input","mongo",1,model));
        var intents = mock(PipelineIntentStore.class);
        var bindings = mock(ConnectorBindingStore.class);
        when(bindings.load(any())).thenReturn(Optional.empty());
        when(configuration.preparations()).thenReturn(mock(PipelineStatePreparations.class));
        when(intents.connectorBindings()).thenReturn(bindings);
        when(configuration.cacheRecoveries()).thenReturn(mock(CacheRecoveryStore.class));
        when(configuration.intents()).thenReturn(intents);
        when(configuration.artifacts()).thenReturn(memory.artifacts());when(configuration.pipelineStates()).thenReturn(mappings);
        when(mappings.read("flow")).thenReturn(Optional.of(new PipelineStateMapping("flow",2,PipelineStateMapping.Phase.ACTIVE,null)));
        when(configuration.capturePreparations()).thenReturn(captures);when(captures.read(BUSINESS,preparation.captureId())).thenReturn(Optional.of(preparation));
        when(configuration.startPlanningCapture(any(),eq(BUSINESS),anyString()))
                .thenAnswer(call -> captures.read(BUSINESS,call.getArgument(2)));
        when(bound.preparation()).thenReturn(new CachePreparation("auth",new CacheAuthScope("cluster",1,StorageBinding.Mode.OP,"cache",1)));
        when(bound.cache()).thenReturn(cache);when(cache.schemas(eq(BUSINESS),any())).thenReturn(memory.schemas());
        when(cache.srs(eq(BUSINESS),any())).thenReturn(new SrsStores(chains,mock(SrsModelStore.class),mock(SrsLogStore.class),consumers));
        when(cache.observationCursor(eq(BUSINESS),any(),any())).thenAnswer(call -> {
            call.<Runnable>getArgument(2).run();
            return consumers.observationCursor(call.getArgument(1));
        });
        when(cache.workloadClaims(BUSINESS)).thenReturn(claims);
        when(consumers.attached(physical)).thenReturn(topology(2));
        var ack=new ChainPosition(new SourceOrder(2,2),"new-physical-confirmation");
        var offset=new ConsumerOffset(SrsConsumerId.of("flow","input").value(),Map.of("orders",2L),ack,List.of(),null,0L,Map.of("orders",ack),ConsumerProgressKind.SRS);
        when(consumers.observationCursor(topology(2).consumers().getFirst().context())).thenReturn(Optional.of(offset));
        when(meta.read(physical)).thenReturn(Optional.of(new SrsMeta(physical,ack,List.of(offset),List.of(),null,2,null,true)));
        when(meta.read(canonical)).thenThrow(new TapstateException(IoError.CAPTURE_STATE_REBUILD_REQUIRED,Map.of("capture",preparation.captureId()),null));
        port=spy(new ThreeLayerStorePort(configuration,bound,ignored -> {throw new AssertionError("observation cannot prepare state");}));
        doReturn(meta).when(port).meta();
    }
    private SrsConsumerTopology topology(long generation) {
        var fence=new WorkloadClaimFence(new WorkloadClaimKey("cluster",WorkloadClaimType.PIPELINE_ACTUATION,"flow"),new WorkloadOwner("node","boot"),1,1,1);
        return new SrsConsumerTopology(BUSINESS,physical,1,List.of(new SrsConsumerMembership(
                new SrsConsumerContext(new SrsConsumerKey(physical,"flow","input"),generation),1,false,Set.of("orders"),fence)));
    }
    @Test void currentObservationReadsOnlyTheExactAttachedReplacementAndNeverTheRetiredCanonicalRoot() {
        assertThat(new StoreBackedSinkPositions(port).apply("flow")).containsOnly(entry("orders","new-physical-confirmation"));
        var chains=new StoreBackedPipelineChains(port);
        assertThat(chains.of("flow")).extracting(io.tapstate.control.core.PipelineChains.Chain::chainId).containsExactly(physical);
        assertThat(chains.progressChainsOf("flow")).containsExactly(physical);
        verify(meta,never()).read(canonical);verify(captures,never()).issueFirstCreate(any());
    }
    @Test
    void anExistingLegacyReaderKeepsItsOwnConfirmedPositionUntilItsMembershipIsDetached() {
        var legacy = legacyPreparation("srs-recovery-previous");
        var member = legacyMember(legacy);
        when(consumers.findMembership(member.context().key())).thenReturn(Optional.of(member));
        var position = new ChainPosition(new SourceOrder(1, 5), "legacy-confirmation");
        var offset = new ConsumerOffset(member.context().key().consumerId(), Map.of("orders", 5L),
                position, List.of(), null, 0L, Map.of("orders", position), ConsumerProgressKind.SRS);
        when(consumers.observationCursor(member.context())).thenReturn(Optional.of(offset));

        var positions = new StoreBackedSinkPositions(port);
        assertThat(positions.apply("flow")).containsOnly(entry("orders", "legacy-confirmation"));
        verify(consumers, never()).observationCursor(topology(2).consumers().getFirst().context());

        when(consumers.findMembership(member.context().key())).thenReturn(Optional.of(
                new SrsConsumerMembership(member.context(), 2, true, Set.of(), member.commandFence())));
        assertThat(positions.apply("flow")).containsOnly(entry("orders", "new-physical-confirmation"));
    }

    @Test
    void aRetainedLegacyBindingCannotAuthorizeAReadWithoutTheOriginalMembership() {
        var legacy = legacyPreparation("mck-stable");
        var member = legacyMember(legacy);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "flow", 2);
        var notes = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(scope, legacy.canonicalChainId()), 1);
        var binding = new ConnectorRunBindings.Binding("input", PipelineNode.Purpose.CAPTURE, source.connector(),
                "1.0", "a".repeat(64), notes, legacy.captureId(), legacy.chainId());
        when(configuration.intents().connectorBindings().load(scope)).thenReturn(
                Optional.of(new ConnectorRunBindings(scope, 1, List.of(binding), null)));

        assertThatThrownBy(() -> new StoreBackedSinkPositions(port).apply("flow"))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
        verify(consumers).findMembership(member.context().key());
        verify(consumers, never()).observationCursor(any());
    }

    @Test
    void topologyNamesTheClaimOfTheAttachedLegacyCaptureAndTheIsolatedIdForAnUnpreparedPipeline() {
        var legacy = legacyPreparation("srs-recovery-previous");
        var member = legacyMember(legacy);
        when(consumers.findMembership(member.context().key())).thenReturn(Optional.of(member));
        var preparations = mock(PipelineStatePreparations.class);
        when(configuration.preparations()).thenReturn(preparations);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "flow", 2);
        var issuer = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node"),
                new WorkloadOwner("node", "boot"), 1, 0, 1);
        when(preparations.read("flow")).thenReturn(Optional.of(new PipelinePreparation("flow", 2,
                PipelinePreparation.Phase.COMPLETE, scope, UUID.randomUUID().toString(), issuer)));

        var topology = new StoreBackedPipelineCaptures(port);
        assertThat(topology.captureIds("flow")).containsExactly(legacy.captureId());

        when(preparations.read("flow")).thenReturn(Optional.of(new PipelinePreparation("flow", 2,
                PipelinePreparation.Phase.UNASSIGNED, null, null, null)));
        assertThat(topology.captureIds("flow")).containsExactly(preparation.captureId());
    }

    @Test
    void aRetainedCaptureGrantMustMatchTheReaderTheStartIsAboutToOpen() {
        var scope = new PipelineIntentScope("cluster", 1, "cache", pipeline.id(), 2);
        var selected = SourceCaptureResolution.forPipeline(pipeline, source, model).orElseThrow();
        var bindings = configuration.intents().connectorBindings();
        var artifact = "a".repeat(64);
        var note = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(scope, selected.chainId().value()), 1);
        var capture = new ConnectorRunBindings.Binding("input", PipelineNode.Purpose.CAPTURE, source.connector(),
                "1.0", artifact, note, preparation.captureId(), selected.chainId().value());
        when(bindings.load(scope)).thenReturn(Optional.of(new ConnectorRunBindings(scope, 1, List.of(capture), null)));
        assertThat(port.startReadsSameCapture(scope, selected, selected, artifact)).isTrue();
        assertThat(port.startReadsSameCapture(scope, selected, selected, "b".repeat(64))).isFalse();
        assertThat(port.startPlanningDirectNotes(scope, selected, artifact)).isEmpty();
        var replacement = new SourceCaptureResolution(selected.sourceId(), selected.config(), selected.tables(),
                selected.srsKey(), new io.tapstate.runtime.srs.MiningChainId("replacement"));
        assertThat(port.startReadsSameCapture(scope, replacement, selected, artifact)).isFalse();
    }

    @Test
    void directReaderNotesAreScopedToTheRecordedArtifactAndPreparedGeneration() {
        var scope = new PipelineIntentScope("cluster", 1, "cache", pipeline.id(), 2);
        var selected = SourceCaptureResolution.forPipeline(pipeline, source, model).orElseThrow();
        var notes = mock(RequiredNoteStore.class);
        when(configuration.requiredNotes()).thenReturn(notes);
        when(notes.guardedBy(any())).thenReturn(notes);
        var global = new RequiredNoteScope(ThreeLayerStorePort.startGlobalNotes(scope), 1);
        when(notes.open(global.owner())).thenReturn(global);
        var artifact = "a".repeat(64);
        String namespace = io.tapstate.adapters.pdk.ConnectorStateNamespace.of(new PipelineNode("flow", "input"),
                PipelineNode.Purpose.CAPTURE);
        var primary = new RequiredNoteScope(new RequiredNoteOwner(1, namespace, RequiredNoteOwner.Kind.PIPELINE,
                scope.pipelineId(), scope.stateGeneration()), 3);
        var bindings = configuration.intents().connectorBindings();
        assertThat(port.startPlanningDirectNotes(scope, selected, artifact)).isEmpty();
        var capture = new ConnectorRunBindings.Binding("input", PipelineNode.Purpose.CAPTURE, source.connector(),
                "1.0", artifact, primary, null, null);
        when(bindings.load(scope)).thenReturn(Optional.of(new ConnectorRunBindings(scope, 1, List.of(capture), null)));
        assertThat(port.startPlanningDirectNotes(scope, selected, "b".repeat(64))).isEmpty();
        var scopes = port.startPlanningDirectNotes(scope, selected, artifact).orElseThrow();
        assertThat(scopes.open(namespace)).isEqualTo(primary);
        assertThat(scopes.open(global.owner().namespace())).isEqualTo(global);
    }

    @Test
    void anUnassignedGenerationNeedsNoPrivateReaderAndAPreparedOneLoadsItsOwnCursor() {
        var scope = new PipelineIntentScope("cluster", 1, "cache", pipeline.id(), 2);
        var selected = DirectChannelPreparation.of(scope, source, ReadMode.CDC_ONLY, null, List.of("orders"));
        var preparations = mock(PipelineStatePreparations.class);
        when(configuration.preparations()).thenReturn(preparations);
        assertThatThrownBy(() -> port.startPlanningDirect(selected)).isInstanceOf(TapstateException.class);
        when(preparations.read(pipeline.id())).thenReturn(Optional.of(new PipelinePreparation(pipeline.id(), 2,
                PipelinePreparation.Phase.UNASSIGNED, null, null, null)));
        assertThat(port.startPlanningDirect(selected)).isEmpty();
        verify(cache, never()).directChannels(eq(BUSINESS), any());
        var facts = mock(PipelinePreparation.class);
        when(facts.scope()).thenReturn(scope);
        when(preparations.read(pipeline.id())).thenReturn(Optional.of(facts));
        var channels = mock(DirectChannelStore.class);
        var progress = mock(DirectChannelProgress.class);
        when(cache.directChannels(eq(BUSINESS), any())).thenReturn(channels);
        when(channels.load(selected.context())).thenReturn(progress);
        assertThat(port.startPlanningDirect(selected)).contains(progress);
    }

    @Test
    void aCaptureWithoutRunBindingsCanUseOnlyItsOriginalPreparedChainAndSettings() {
        var scope = new PipelineIntentScope("cluster", 1, "cache", pipeline.id(), 2);
        var resolved = SourceCaptureResolution.forPipeline(pipeline, source, model).orElseThrow();
        var canonicalReader = new SourceCaptureResolution(resolved.sourceId(), resolved.config(), resolved.tables(),
                resolved.srsKey(), new io.tapstate.runtime.srs.MiningChainId(canonical));
        var selected = new SourceCaptureResolution(canonicalReader.sourceId(), canonicalReader.config(),
                canonicalReader.tables(), canonicalReader.srsKey(), new io.tapstate.runtime.srs.MiningChainId(physical));
        String hash = "a".repeat(64);
        var owner = PipelineConnectorExecutions.chainOwner(scope, canonical);
        var original = new RequiredNoteScope(owner, 1);
        var notes = mock(RequiredNoteStore.class);
        when(configuration.requiredNotes()).thenReturn(notes);
        when(notes.guardedBy(any())).thenReturn(notes);
        when(notes.open(owner)).thenReturn(original);
        when(notes.originIfPresent(original)).thenReturn(Optional.empty());
        assertThat(port.startReadsSameCapture(scope, canonicalReader, canonicalReader, hash)).isFalse();
        assertThat(port.startReadsSameCapture(scope, selected, canonicalReader, hash)).isFalse();
        var origin = io.tapstate.adapters.pdk.ConnectorNoteOrigin.capture(source.connector(), hash, source.config());
        when(notes.originIfPresent(original)).thenReturn(Optional.of(origin));
        assertThat(port.startReadsSameCapture(scope, selected, canonicalReader, hash)).isTrue();
        assertThat(port.startReadsSameCapture(scope, selected, canonicalReader, "b".repeat(64))).isFalse();
        when(configuration.startPlanningCapture(scope, BUSINESS, preparation.captureId())).thenReturn(Optional.empty());
        assertThat(port.startReadsSameCapture(scope, selected, canonicalReader, hash)).isFalse();
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"true,true,true,none", "true,false,true,none", "false,false,true,none",
            "false,false,false,none", "true,false,false,none", "true,true,true,recovery", "false,false,true,recovery",
            "true,true,true,handoff", "false,false,true,handoff"})
    void unboundReaderBlocksOnItsPendingUpdateEvenAfterAnUpgrade(boolean repeated, boolean authored, boolean upgrade, String version) {
        boolean versioned = !version.equals("none");
        boolean handoff = version.equals("handoff");
        var scope = new PipelineIntentScope("cluster", 1, "cache", pipeline.id(), 2);
        var saved = new SourceResource("input", null, "mongo", Map.of("preImage", true), SourceMode.CDC,
                List.of(TableRef.literal("orders")), source.srs(), null);
        var ref = new SourceRef.Spec("input", true, repeated ? Map.of("preImage", true) : Map.of(), null);
        var flow = new PipelineResource("flow", null, List.of(ref), null, null, null, null, null);
        var selection = SourceCaptureResolution.forPipeline(flow, saved, model).orElseThrow().forNativeScope(flow, saved);
        String chain = authored ? PipelineSourceConfig.authoredChain(ref, saved) : PipelineSourceConfig.chain(ref, saved);
        if (versioned) {
            var current = new CapturePreparation(BUSINESS, CapturePreparation.Mode.SHARED_SRS, selection.chainId().value(),
                    SourceCaptureIdentity.sharedCapture(selection.chainId().value()),
                    SourceCaptureIdentity.physical(saved.connector(), saved.config()), UUID.randomUUID().toString());
            when(captures.read(BUSINESS, current.captureId())).thenReturn(Optional.of(current));
            chain = SourceCaptureIdentity.versionedSharedChain(chain, "a".repeat(64),
                    handoff ? PipelineConnectorExecutions.discriminator(scope, 1) : null);
        }
        if (version.equals("recovery")) {
            var recovered = mock(PipelineCacheRecovery.class);
            when(recovered.targetScope()).thenReturn(scope);
            var recoveries = mock(CacheRecoveryStore.class);
            when(configuration.cacheRecoveries()).thenReturn(recoveries);
            when(recoveries.readForCaptureStartup(scope.pipelineId())).thenReturn(Optional.of(recovered));
        }
        var old = new CapturePreparation(BUSINESS, CapturePreparation.Mode.SHARED_SRS, chain,
                SourceCaptureIdentity.sharedCapture(chain), SourceCaptureIdentity.physical(saved.connector(), saved.config()),
                UUID.randomUUID().toString());
        when(captures.read(BUSINESS, old.captureId())).thenReturn(Optional.of(old));
        var member = legacyMember(old);
        if (handoff) {
            var identity = new SourceBindingIdentity("input", UUID.randomUUID().toString(), 1);
            when(configuration.retainedCaptureSourceBinding("input")).thenReturn(
                    Optional.of(new SourceBindingSnapshot(saved, "c".repeat(64), identity)));
            member = new SrsConsumerMembership(member.context(), member.revision(), false, member.tables(), member.commandFence(), identity);
            when(consumers.forPipeline(scope)).thenReturn(List.of(member));
        }
        var key = member.context().key();
        when(consumers.findMembership(key)).thenReturn(Optional.of(member));
        var log = mock(SrsLogStore.class);
        when(configuration.startAdmissionEnabled()).thenReturn(true);
        when(cache.startPlanningSrs(eq(BUSINESS), any())).thenReturn(new SrsStores(chains, mock(SrsModelStore.class), log, consumers));
        var notes = mock(RequiredNoteStore.class);
        when(configuration.requiredNotes()).thenReturn(notes);
        when(notes.guardedBy(any())).thenReturn(notes);
        var token = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(scope, chain), 1);
        when(notes.open(token.owner())).thenReturn(token);
        var artifact = new io.tapstate.adapters.pdk.ConnectorRef(List.of(), "unused", "1.0", null, null, "a".repeat(64), false);
        when(notes.originIfPresent(token)).thenReturn(Optional.of(io.tapstate.adapters.pdk.ConnectorNoteOrigin.capturePipeline(
                saved.connector(), artifact, saved.config(), authored ? ref.nodeConfig() : Map.of())));
        if (version.equals("recovery")) {
            var owner = RequiredNoteOwner.forNode(1, new PipelineNode("flow", "input"), PipelineNode.Purpose.CAPTURE, 2);
            var original = new RequiredNoteScope(owner, 1);
            when(notes.open(owner)).thenReturn(original);
            var pinned = notes.originIfPresent(token);
            when(notes.originIfPresent(original)).thenReturn(pinned);
        }
        var local = mock(io.tapstate.adapters.pdk.LocalConnectorArtifacts.class);
        when(local.resolve("mongo")).thenReturn(upgrade ? new io.tapstate.adapters.pdk.ConnectorRef(
                List.of(), "unused", "2.0", null, null, "b".repeat(64), false) : artifact);
        when(local.resolve("mongo", artifact.contentHash())).thenReturn(artifact);
        var position = new ChainPosition(new SourceOrder(1, 9), "confirmed");
        var cursor = new ConsumerOffset(key.consumerId(), Map.of("orders", 9L), position, List.of(),
                null, 0, Map.of("orders", position), ConsumerProgressKind.SRS);
        var progress = new SrsConsumerProgress(member.context(), 1, 1, cursor, null, null, Map.of("orders", 9L));
        var state = new SrsChainState(chain, old.captureId(), null, 1, Set.of("orders"), Set.of("orders"), 0, null, null, 1, 1);
        when(consumers.planningProgress(scope, chain, Set.of("input")))
                .thenReturn(Optional.of(new SrsConsumerStore.PlanningProgress(state, List.of(progress))));
        var selected = port.startPlanningDescriptor(scope, flow, saved, selection).orElseThrow();
        assertThat(selected.chainId().value()).isEqualTo(chain);
        String ring = selected.ringName("orders");
        when(log.bounds(ring)).thenReturn(new SrsLogBounds(10, -1));
        var fence = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.CAPTURE, old.captureId()),
                new WorkloadOwner("node", "boot"), 1, 0, 1);
        when(log.cdcCapabilityRanges(ring, 10, 10)).thenReturn(List.of(new SrsCdcCapabilityRange(10, 10, 1, fence,
                Map.of(Op.UPDATE, new CdcEventCapability(CdcEventCapability.Emission.SUPPORTED, CdcEventCapability.BeforeImage.NONE)))));
        when(log.activeCdcCapabilities(ring, 1)).thenReturn(Map.of(Op.UPDATE,
                new CdcEventCapability(CdcEventCapability.Emission.SUPPORTED, CdcEventCapability.BeforeImage.FULL)));
        var required = new CdcUnwindRequirements.Subject("input", "expand", Op.UPDATE, "items",
                io.tapstate.control.core.CdcStartEvidence.Requirement.FULL_OLD_ROW,
                io.tapstate.control.core.CdcStartEvidence.PathEvidence.AVAILABLE);
        var input = new StoreBackedDagSource.CdcStartInput(required, "orders", selection, saved);
        var assessment = new NativeCdcStartAssessment(port, flow, scope, () -> {}, local, () -> List.of(input));
        var clock = java.time.Clock.systemUTC();
        var shared = new PipelinePreparationInputs("a".repeat(64), Map.of("input", "b".repeat(64)),
                Map.of("input", Set.of("orders")), List.of());
        when(cache.retainedSourceRoutes(eq(scope), any())).thenReturn(shared);
        assertThat(assessment.evaluate(clock, clock.instant().plusSeconds(3), false)).singleElement().satisfies(finding -> {
            assertThat(finding.behavior()).isEqualTo(io.tapstate.control.core.StartFinding.Behavior.BLOCK);
            assertThat(finding.params()).containsEntry("first", 10L);
        });
        if (version.equals("recovery")) {
            when(consumers.forPipeline(scope)).thenReturn(List.of(member));
            var changed = new SourceResource("input", null, saved.connector(), saved.config(), SourceMode.CDC,
                    List.of(TableRef.literal("orders")), new Srs("changed", null, null, null, true), null);
            var moved = SourceCaptureResolution.forPipeline(flow, changed, model).orElseThrow().forNativeScope(flow, changed);
            var next = new CapturePreparation(BUSINESS, CapturePreparation.Mode.SHARED_SRS, moved.chainId().value(),
                    SourceCaptureIdentity.sharedCapture(moved.chainId().value()), old.sourceIdentityHash(), UUID.randomUUID().toString());
            when(captures.read(BUSINESS, next.captureId())).thenReturn(Optional.of(next));
            assertThatThrownBy(() -> port.startPlanningDescriptor(scope, flow, changed, moved))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(IoError.PIPELINE_STATE_REBUILD_REQUIRED));
            assertThat(port.startPlanningDescriptor(scope, flow, saved, selection)).contains(selected);
            when(consumers.forPipeline(scope)).thenReturn(List.of());
        }
        if (authored && !versioned) {
            var canonical = selection.chainId().value();
            var other = new CapturePreparation(BUSINESS, CapturePreparation.Mode.SHARED_SRS, canonical,
                    SourceCaptureIdentity.sharedCapture(canonical), old.sourceIdentityHash(), UUID.randomUUID().toString());
            when(captures.read(BUSINESS, other.captureId())).thenReturn(Optional.of(other));
            var second = legacyMember(other);
            when(consumers.findMembership(second.context().key())).thenReturn(Optional.of(second));
            when(consumers.forPipeline(scope)).thenReturn(List.of(member, second));
            var ack = new ChainPosition(new SourceOrder(1, 3), "normalized");
            var offset = new ConsumerOffset(key.consumerId(), Map.of("orders", 3L), ack, List.of(),
                    null, 0, Map.of("orders", ack), ConsumerProgressKind.SRS);
            var alternate = new SrsConsumerProgress(second.context(), 1, 1, offset, null, null, Map.of("orders", 3L));
            var root = new SrsChainState(canonical, other.captureId(), null, 1, Set.of("orders"), Set.of("orders"), 0, null, null, 1, 1);
            when(consumers.planningProgress(scope, canonical, Set.of("input")))
                    .thenReturn(Optional.of(new SrsConsumerStore.PlanningProgress(root, List.of(alternate))));
            assertThat(assessment.evaluate(clock, clock.instant().plusSeconds(3), false)).singleElement().satisfies(finding ->
                    assertThat(finding.params()).containsEntry("reasonCode", "TS0480016").doesNotContainKey("first"));
            when(consumers.forPipeline(scope)).thenReturn(List.of(member));
            when(consumers.findMembership(second.context().key())).thenReturn(Optional.empty());
        }
        var direct = DirectChannelPreparation.of(scope, saved, SourceRef.spec("input", false),
                ReadMode.SNAPSHOT_AND_CDC, null, Set.of("orders"));
        when(cache.retainedSourceRoutes(eq(scope), any())).thenReturn(new PipelinePreparationInputs(
                shared.pipelineHash(), shared.sourceHashes(), shared.selectedTables(), List.of(direct)));
        assertThat(assessment.evaluate(clock, clock.instant().plusSeconds(3), false)).singleElement().satisfies(finding -> {
            assertThat(finding.behavior()).isEqualTo(io.tapstate.control.core.StartFinding.Behavior.WARN);
            assertThat(finding.params()).doesNotContainKey("first");
        });
        if (!upgrade && !authored && !versioned) {
            // A first shared join after direct delivery has no dormant shared cursor.
            when(consumers.findMembership(key)).thenReturn(Optional.empty());
            when(consumers.forPipeline(scope)).thenReturn(List.of());
            when(consumers.planningProgress(scope, chain, Set.of("input")))
                    .thenReturn(Optional.of(new SrsConsumerStore.PlanningProgress(state, List.of())));
            var models = port.startPlanningSrs().models();
            when(models.publishedForNewSnapshot(chain, Map.of("orders", ring))).thenReturn(Optional.of(Map.of()));
            when(log.bounds(ring)).thenReturn(new SrsLogBounds(10, 9));
            var cdc = new PipelineResource("flow", null, List.of(ref), null, null, null,
                    new Settings(null, null, null, null, ReadMode.CDC_ONLY, "earliest"), null);
            var channel = DirectChannelPreparation.of(scope, saved, SourceRef.spec("input", false),
                    ReadMode.CDC_ONLY, "earliest", Set.of("orders"));
            when(cache.retainedSourceRoutes(eq(scope), any())).thenReturn(new PipelinePreparationInputs(
                    shared.pipelineHash(), shared.sourceHashes(), shared.selectedTables(), List.of(channel)));
            var first = new NativeCdcStartAssessment(port, cdc, scope, () -> {}, local, () -> List.of(input));
            var completed = mock(PipelinePreparation.class);
            when(completed.phase()).thenReturn(PipelinePreparation.Phase.COMPLETE);
            when(completed.scope()).thenReturn(scope);
            when(configuration.preparations().read(scope.pipelineId())).thenReturn(Optional.of(completed));
            assertThat(first.evaluate(clock, clock.instant().plusSeconds(3), false)).singleElement().satisfies(finding -> {
                assertThat(finding.behavior()).isEqualTo(io.tapstate.control.core.StartFinding.Behavior.WARN);
                assertThat(finding.code()).isEqualTo(io.tapstate.control.core.StartCheckCode.CDC_BEFORE_IMAGE_UNVERIFIED);
                assertThat(finding.params()).containsEntry("reason", "evidence-unverified").doesNotContainKeys("first", "last");
                var catalog = io.tapstate.messages.MessageCatalog.bundled();
                io.tapstate.control.core.StartCheckMessages text = (code, params) -> catalog.render(code, params).message();
                assertThat(text.renderText(finding.code(), finding.params())).contains("input/orders", "expand", "UPDATE");
            });
            when(cache.retainedSourceRoutes(eq(scope), any())).thenReturn(shared);
            assertThat(first.evaluate(clock, clock.instant().plusSeconds(3), false)).singleElement().satisfies(finding ->
                    assertThat(finding.params()).containsEntry("first", 10L));
            when(configuration.preparations().read(scope.pipelineId())).thenReturn(Optional.of(
                    new PipelinePreparation(scope.pipelineId(), 2, PipelinePreparation.Phase.UNASSIGNED, null, null, null)));
            assertThat(first.evaluate(clock, clock.instant().plusSeconds(3), false)).singleElement().satisfies(finding ->
                    assertThat(finding.params()).containsEntry("first", 10L));
            when(consumers.findMembership(key)).thenReturn(Optional.of(member));
            when(consumers.planningProgress(scope, chain, Set.of("input")))
                    .thenReturn(Optional.of(new SrsConsumerStore.PlanningProgress(state, List.of(progress))));
        }
        when(cache.retainedSourceRoutes(eq(scope), any())).thenReturn(shared);
        var pending = log.cdcCapabilityRanges(ring, 10, 10);
        when(log.cdcCapabilityRanges(ring, 10, 10)).thenAnswer(call -> {
            when(consumers.findMembership(key)).thenReturn(Optional.empty());
            return pending;
        });
        assertThat(assessment.evaluate(clock, clock.instant().plusSeconds(3), false)).singleElement().satisfies(finding ->
                assertThat(finding.behavior()).isEqualTo(io.tapstate.control.core.StartFinding.Behavior.WARN));
    }

    private CapturePreparation legacyPreparation(String chain) {
        String original = "mck-stable";
        String operation = UUID.randomUUID().toString();
        var legacy = new CapturePreparation(BUSINESS, CapturePreparation.Mode.SHARED_SRS, chain,
                SourceCaptureIdentity.sharedCapture(original), preparation.sourceIdentityHash(), operation,
                original, chain.equals(original) ? operation : UUID.randomUUID().toString());
        when(captures.read(BUSINESS, legacy.captureId())).thenReturn(Optional.of(legacy));
        return legacy;
    }

    private SrsConsumerMembership legacyMember(CapturePreparation legacy) {
        var fence = topology(2).consumers().getFirst().commandFence();
        var context = new SrsConsumerContext(new SrsConsumerKey(legacy.chainId(), "flow", "input"), 2);
        return new SrsConsumerMembership(context, 1, false, Set.of("orders"), fence);
    }

    @Test void observingOnePipelineDoesNotReadASiblingConsumersSnapshot() {
        var target = topology(2).consumers().getFirst();
        var siblingContext = new SrsConsumerContext(new SrsConsumerKey(physical,"sibling","input"),1);
        var sibling = new SrsConsumerMembership(siblingContext,1,false,Set.of("orders"),
                new WorkloadClaimFence(new WorkloadClaimKey("cluster",WorkloadClaimType.PIPELINE_ACTUATION,"sibling"),
                        new WorkloadOwner("node","boot"),1,1,1));
        when(consumers.attached(physical)).thenReturn(new SrsConsumerTopology(BUSINESS,physical,2,List.of(target,sibling)));
        var offset = meta.read(physical).orElseThrow().consumerOffset(SrsConsumerId.of("flow","input").value()).orElseThrow();
        when(consumers.observationCursor(target.context())).thenReturn(Optional.of(offset));
        when(consumers.observationCursor(siblingContext)).thenReturn(Optional.of(new ConsumerOffset(
                siblingContext.key().consumerId(),Map.of(),null,List.of(),null,0L)));
        when(chains.load(physical)).thenReturn(Optional.of(new SrsChainState(physical,preparation.captureId(),null,2,
                Set.of("orders"),Set.of("orders"),0,null,null,2,2)));
        doCallRealMethod().when(port).meta();

        assertThat(new StoreBackedSinkPositions(port).apply("flow"))
                .containsOnly(entry("orders","new-physical-confirmation"));
        verify(consumers).observationCursor(target.context());
        verify(consumers,never()).attached(anyString());
        verify(consumers,never()).observationCursor(siblingContext);
    }
    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void nativeStartPlanningReadsEveryOwnSourceWithoutReadingSiblingCursors(int sourceCount) {
        var sources = new ArrayList<SourceRef>();
        var members = new ArrayList<SrsConsumerMembership>();
        var own = new ArrayList<SrsConsumerContext>();
        var values = new ArrayList<SrsConsumerProgress>();
        for (int index = 0; index < sourceCount; index++) {
            String id = index == 0 ? source.id() : "second-input";
            var selected = new SourceResource(id,null,source.connector(),source.config(),source.mode(),source.tables(),source.srs(),null);
            memory.artifacts().save(selected);
            memory.schemas().save(new DiscoveredSourceModel(id,source.connector(),1,model));
            sources.add(SourceRef.spec(id,true));
            var context = new SrsConsumerContext(new SrsConsumerKey(physical,pipeline.id(),id),2);
            own.add(context);
            members.add(new SrsConsumerMembership(context,1,false,Set.of("orders"),topology(2).consumers().getFirst().commandFence()));
            var offset = new ConsumerOffset(context.key().consumerId(),Map.of("orders",2L),null,List.of(),null,0L,Map.of(),ConsumerProgressKind.SRS);
            when(consumers.cursor(context)).thenReturn(Optional.of(offset));
            values.add(new SrsConsumerProgress(context,1,0,offset,null,null,Map.of()));
        }
        var selectedPipeline = new PipelineResource(pipeline.id(),null,sources,null,null,null,null,null);
        memory.artifacts().save(selectedPipeline);
        var sibling = new SrsConsumerContext(new SrsConsumerKey(physical,"sibling",source.id()),1);
        members.add(new SrsConsumerMembership(sibling,1,false,Set.of("orders"),
                new WorkloadClaimFence(new WorkloadClaimKey("cluster",WorkloadClaimType.PIPELINE_ACTUATION,"sibling"),
                        new WorkloadOwner("node","boot"),1,1,1)));
        when(consumers.attached(physical)).thenReturn(new SrsConsumerTopology(BUSINESS,physical,3,members));
        when(consumers.cursor(sibling)).thenThrow(new AssertionError("start planning must not load another pipeline's private cursor"));
        var state = new SrsChainState(physical,preparation.captureId(),null,2,
                Set.of("orders"),Set.of("orders"),0,null,null,members.size(),3);
        when(chains.load(physical)).thenReturn(Optional.of(state));
        var scope = new PipelineIntentScope(BUSINESS.clusterId(),BUSINESS.bindingVersion(),BUSINESS.cacheIncarnation(),pipeline.id(),2);
        var ids = own.stream().map(context -> context.key().sourceId()).collect(java.util.stream.Collectors.toSet());
        when(consumers.startLoadProgress(scope,physical,ids)).thenReturn(Optional.of(new SrsConsumerStore.PlanningProgress(state,values)));
        when(cache.startPlanningSrs(eq(BUSINESS),any())).thenReturn(new SrsStores(chains,mock(SrsModelStore.class),mock(SrsLogStore.class),consumers));

        var reads = new StoreBackedPipelineWriteTargets(port).capture(port,new StoreBackedPipelineChains(port),selectedPipeline,Optional.empty());
        assertThat(reads.progressChains().get()).containsExactly(physical);
        var progress = reads.progress().apply(physical).orElseThrow();
        reads.verify().run();
        assertThat(progress.consumerOffsets()).extracting(ConsumerOffset::pipelineId)
                .containsExactlyInAnyOrderElementsOf(own.stream().map(context -> context.key().consumerId()).toList());
        assertThat(StartLoad.of(null,pipeline.id(),List.of(progress))).isEqualTo(StartLoad.RESUME);
        verify(consumers,times(1)).startLoadProgress(scope,physical,ids);
        verify(consumers,never()).progress(any());
        verify(consumers,never()).cursor(sibling);
        verify(consumers,never()).attached(physical);
    }
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void nativeStartPlanningTreatsOnlyAnOlderDetachedMembershipAsAbsent(boolean detached) {
        var old = topology(1).consumers().getFirst();
        var marker = new SrsConsumerMembership(old.context(),old.revision(),detached,
                detached ? Set.of() : old.tables(),old.commandFence());
        when(consumers.attached(physical)).thenReturn(new SrsConsumerTopology(BUSINESS,physical,2,
                detached ? List.of() : List.of(marker)));
        var scope = new PipelineIntentScope(BUSINESS.clusterId(),BUSINESS.bindingVersion(),BUSINESS.cacheIncarnation(),pipeline.id(),2);
        if (detached) when(consumers.startLoadProgress(scope,physical,Set.of(source.id())))
                .thenReturn(Optional.of(new SrsConsumerStore.PlanningProgress(new SrsChainState(physical,preparation.captureId(),null,2,
                        Set.of("orders"),Set.of("orders"),0,null,null,0,2),List.of())));
        else when(consumers.startLoadProgress(scope,physical,Set.of(source.id())))
                .thenThrow(new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE,Map.of("chain",physical),null));
        when(cache.startPlanningSrs(eq(BUSINESS),any())).thenReturn(new SrsStores(chains,mock(SrsModelStore.class),mock(SrsLogStore.class),consumers));
        var reads = new StoreBackedPipelineWriteTargets(port).capture(port,new StoreBackedPipelineChains(port),pipeline,Optional.empty());
        if (detached) assertThat(reads.progressChains().get()).isEmpty();
        else assertThatThrownBy(() -> reads.progressChains().get()).isInstanceOf(TapstateException.class);
    }

    @ParameterizedTest @ValueSource(strings={"snapshot","direct"})
    void nativePrivateModesUseTheSameOwnOnlyPlanningSnapshot(String mode) {
        boolean snapshot=mode.equals("snapshot");
        var selected=new PipelineResource(pipeline.id(),null,List.of(SourceRef.spec(source.id(),snapshot)),null,null,null,
                snapshot ? new Settings(null,null,null,null,ReadMode.SNAPSHOT_ONLY,null) : null,null);
        memory.artifacts().save(selected);
        String chain=SourceCaptureResolution.forPipeline(selected,source,model).orElseThrow().chainId().value();
        var context=new SrsConsumerContext(new SrsConsumerKey(chain,pipeline.id(),source.id()),2);
        var offset=new ConsumerOffset(context.key().consumerId(),Map.of("orders",2L),null,List.of(),null,0L,Map.of(),ConsumerProgressKind.SRS);
        var progress=new SrsConsumerProgress(context,1,0,offset,null);
        var state=new SrsChainState(chain,"original-capture",null,2,Set.of("orders"),Set.of("orders"),0,null,null,1,1);
        var scope=new PipelineIntentScope(BUSINESS.clusterId(),BUSINESS.bindingVersion(),BUSINESS.cacheIncarnation(),pipeline.id(),2);
        when(consumers.startLoadProgress(scope,chain,Set.of(source.id())))
                .thenReturn(Optional.of(new SrsConsumerStore.PlanningProgress(state,List.of(progress))));
        when(cache.startPlanningSrs(eq(BUSINESS),any())).thenReturn(new SrsStores(chains,mock(SrsModelStore.class),mock(SrsLogStore.class),consumers));
        when(consumers.attached(chain)).thenThrow(new AssertionError("private-mode planning must not enumerate peer payloads"));
        var reads=new StoreBackedPipelineWriteTargets(port).capture(port,new StoreBackedPipelineChains(port),selected,Optional.empty());
        assertThat(reads.progressChains().get()).containsExactly(chain);
        assertThat(StartLoad.of(null,pipeline.id(),List.of(reads.progress().apply(chain).orElseThrow()))).isEqualTo(StartLoad.RESUME);
        reads.verify().run();
        verify(consumers,times(1)).startLoadProgress(scope,chain,Set.of(source.id()));
        verify(consumers,never()).attached(chain); verifyNoInteractions(captures);
    }

    @Test void nativeStartPlanningGroupsOnlySourcesOnTheSamePhysicalChain() {
        var second=new SourceResource("second-input",null,source.connector(),source.config(),source.mode(),source.tables(),
                new Srs("second",null,null,null,true),null);
        var selected=new PipelineResource(pipeline.id(),null,List.of(SourceRef.spec(source.id(),true),SourceRef.spec(second.id(),true)),null,null,null,null,null);
        memory.artifacts().saveAll(List.of(second,selected));
        memory.schemas().save(new DiscoveredSourceModel(second.id(),second.connector(),1,model));
        String canonicalSecond=io.tapstate.core.model.PipelineSourceConfig.chain(selected,second);
        var preparedSecond=new CapturePreparation(BUSINESS,CapturePreparation.Mode.SHARED_SRS,"second-physical",
                SourceCaptureIdentity.sharedCapture(canonicalSecond),SourceCaptureIdentity.physical(second.connector(),second.config()),
                UUID.randomUUID().toString(),canonicalSecond,UUID.randomUUID().toString());
        when(captures.read(BUSINESS,preparedSecond.captureId())).thenReturn(Optional.of(preparedSecond));
        var scope=new PipelineIntentScope(BUSINESS.clusterId(),BUSINESS.bindingVersion(),BUSINESS.cacheIncarnation(),pipeline.id(),2);
        for (var descriptor:List.of(Map.entry(source.id(),physical),Map.entry(second.id(),preparedSecond.chainId()))) {
            var context=new SrsConsumerContext(new SrsConsumerKey(descriptor.getValue(),pipeline.id(),descriptor.getKey()),2);
            var offset=new ConsumerOffset(context.key().consumerId(),Map.of("orders",2L),null,List.of(),null,0L,Map.of(),ConsumerProgressKind.SRS);
            var state=new SrsChainState(descriptor.getValue(),"capture",null,2,Set.of("orders"),Set.of("orders"),0,null,null,1,1);
            when(consumers.startLoadProgress(scope,descriptor.getValue(),Set.of(descriptor.getKey())))
                    .thenReturn(Optional.of(new SrsConsumerStore.PlanningProgress(state,List.of(new SrsConsumerProgress(context,1,0,offset,null)))));
        }
        when(cache.startPlanningSrs(eq(BUSINESS),any())).thenReturn(new SrsStores(chains,mock(SrsModelStore.class),mock(SrsLogStore.class),consumers));
        var reads=new StoreBackedPipelineWriteTargets(port).capture(port,new StoreBackedPipelineChains(port),selected,Optional.empty());
        assertThat(reads.progressChains().get()).containsExactly(physical,preparedSecond.chainId());
        assertThat(reads.progress().apply(physical).orElseThrow().consumerOffsets()).hasSize(1);
        assertThat(reads.progress().apply(preparedSecond.chainId()).orElseThrow().consumerOffsets()).hasSize(1);
        reads.verify().run();
        verify(consumers,times(1)).startLoadProgress(scope,physical,Set.of(source.id()));
        verify(consumers,times(1)).startLoadProgress(scope,preparedSecond.chainId(),Set.of(second.id()));
        verify(consumers,never()).attached(anyString());
    }
    @Test void aStoppedOldScopeWithoutAnAttachmentDoesNotInheritTheNewScopesConfirmation() {
        when(consumers.attached(physical)).thenReturn(new SrsConsumerTopology(BUSINESS,physical,0,List.of()));
        when(consumers.observationCursor(topology(2).consumers().getFirst().context())).thenReturn(Optional.empty());
        assertThat(new StoreBackedSinkPositions(port).apply("flow")).isEmpty();
        assertThat(new StoreBackedPipelineChains(port).progressChainsOf("flow")).isEmpty();verifyNoInteractions(meta);
    }
    @Test void aDifferentStateGenerationCannotReadTheReplacementConsumersAcknowledgement() {
        when(consumers.observationCursor(topology(2).consumers().getFirst().context())).thenThrow(
                new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null));
        assertThatThrownBy(() -> new StoreBackedSinkPositions(port).apply("flow")).isInstanceOf(TapstateException.class);verifyNoInteractions(meta);
    }

    @ParameterizedTest
    @ValueSource(strings = {"unrelated", "pipeline", "source", "capture", "storage"})
    void aConfigWriteDuringTheCursorReadRequiresTheOriginalDependencies(String change) {
        var storage = mock(StorageBindingStore.class);
        var binding = bound.preparation();
        when(configuration.bindings()).thenReturn(storage);
        when(storage.cachePreparation()).thenReturn(Optional.of(binding));
        when(configuration.configurationRevision()).thenReturn(1L);
        var context = topology(2).consumers().getFirst().context();
        var offset = consumers.observationCursor(context);
        when(consumers.observationCursor(context)).thenAnswer(call -> {
            when(configuration.configurationRevision()).thenReturn(2L);
            switch (change) {
                case "pipeline" -> memory.artifacts().save(new PipelineResource("flow", null,
                        List.of(SourceRef.spec("input", false)), null, null, null, null, null));
                case "source" -> memory.artifacts().save(new SourceResource("input", null, "mongo",
                        Map.of("host", "new.invalid"), source.mode(), source.tables(), source.srs(), null));
                case "capture" -> when(captures.read(BUSINESS, preparation.captureId())).thenReturn(Optional.empty());
                case "storage" -> when(storage.cachePreparation()).thenReturn(Optional.of(new CachePreparation(
                        "next", new CacheAuthScope("cluster", 2, StorageBinding.Mode.OP, "next-cache", 1))));
            }
            return offset;
        });

        var positions = new StoreBackedSinkPositions(port);
        if (change.equals("unrelated")) {
            assertThat(positions.apply("flow")).containsExactly(entry("orders", "new-physical-confirmation"));
        } else {
            assertThatThrownBy(() -> positions.apply("flow")).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
        }
    }
    @ParameterizedTest
    @ValueSource(strings = {"unrelated", "binding-changed-during-read", "cache-ahead-of-config", "selection-changed", "unbound", "unbound-selection-changed",
            "unbound-source-changed", "unbound-alias", "unbound-absent", "unbound-absent-alias", "unbound-absent-selection-changed", "unbound-absent-source-changed"})
    void theAuthoredSharedRouteReportsTheRetainedDirectAckUntilHandoff(String change) {
        var scope = new PipelineIntentScope("cluster", 1, "cache", "flow", 2);
        if (change.startsWith("unbound-absent")) {
            var completed = mock(PipelinePreparation.class);
            when(completed.phase()).thenReturn(PipelinePreparation.Phase.COMPLETE);
            when(completed.scope()).thenReturn(scope);
            when(configuration.preparations().read(scope.pipelineId())).thenReturn(Optional.of(completed));
        }
        var retainedTable = change.endsWith("selection-changed") ? "inventory" : "orders";
        var retainedSource = change.endsWith("source-changed")
                ? new SourceResource("input", null, "mongo", Map.of("host", "other.invalid"), SourceMode.CDC,
                        source.tables(), source.srs(), null) : source;
        var directRef = SourceRef.spec("input", false);
        if (change.endsWith("-alias")) {
            retainedSource = new SourceResource("database", null, "mongo", source.config(), source.mode(),
                    source.tables(), source.srs(), null);
            directRef = new SourceRef.Spec("database", false, Map.of(), "input");
            var aliased = new PipelineResource("flow", null, List.of(new SourceRef.Spec("database", true, Map.of(), "input")),
                    null, null, null, null, null);
            memory.artifacts().saveAll(List.of(retainedSource, aliased));
            memory.schemas().save(new DiscoveredSourceModel("database", "mongo", 1, model));
        }
        var original = DirectChannelPreparation.of(scope, retainedSource, directRef,
                ReadMode.SNAPSHOT_AND_CDC, null, Set.of(retainedTable));
        var bindings = configuration.intents().connectorBindings();
        var directNotes = new RequiredNoteScope(RequiredNoteOwner.forNode(scope.bindingVersion(),
                new PipelineNode(scope.pipelineId(), "input"), PipelineNode.Purpose.CAPTURE, scope.stateGeneration()), 1);
        var direct = new ConnectorRunBindings.Binding("input", PipelineNode.Purpose.CAPTURE, source.connector(),
                "1.0", "a".repeat(64), directNotes, null, null);
        if (change.startsWith("unbound")) {
            var target = new RequiredNoteScope(RequiredNoteOwner.forNode(scope.bindingVersion(),
                    new PipelineNode(scope.pipelineId(), "sync"), PipelineNode.Purpose.SYNC, scope.stateGeneration()), 1);
            var sink = new ConnectorRunBindings.Binding("sync", PipelineNode.Purpose.SYNC, source.connector(),
                    "1.0", "a".repeat(64), target, null, null);
            when(bindings.load(scope)).thenReturn(change.startsWith("unbound-absent") ? Optional.empty()
                    : Optional.of(new ConnectorRunBindings(scope, 1, List.of(sink), null)));
            String chain = SourceCaptureIdentity.versionedSharedChain(canonical, direct.sha256(), null);
            var old = new CapturePreparation(BUSINESS, CapturePreparation.Mode.SHARED_SRS, chain,
                    SourceCaptureIdentity.sharedCapture(chain), preparation.sourceIdentityHash(), UUID.randomUUID().toString());
            when(captures.read(BUSINESS, old.captureId())).thenReturn(Optional.of(old));
            var member = legacyMember(old);
            when(consumers.forPipeline(scope)).thenReturn(List.of(member));
            when(consumers.findMembership(member.context().key())).thenReturn(Optional.of(member));
            var notes = mock(RequiredNoteStore.class);
            when(configuration.requiredNotes()).thenReturn(notes);
            when(notes.guardedBy(any())).thenReturn(notes);
            var token = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(scope, chain), 1);
            when(notes.open(token.owner())).thenReturn(token);
            when(notes.originIfPresent(token)).thenReturn(Optional.of(
                    io.tapstate.adapters.pdk.ConnectorNoteOrigin.capture(source.connector(), direct.sha256(), source.config())));
            var ack = new ChainPosition(new SourceOrder(1, 2), "dormant-shared");
            when(consumers.observationCursor(member.context())).thenReturn(Optional.of(new ConsumerOffset(
                    member.context().key().consumerId(), Map.of("orders", 2L), ack, List.of(), null, 0,
                    Map.of("orders", ack), ConsumerProgressKind.SRS)));
        } else {
            when(bindings.load(scope)).thenReturn(Optional.of(new ConnectorRunBindings(scope, 1, List.of(direct), null)));
        }
        var retainedChannels = change.equals("cache-ahead-of-config") ? List.<DirectChannelPreparation>of() : List.of(original);
        when(cache.retainedSourceRoutes(eq(scope), any())).thenReturn(new PipelinePreparationInputs(
                "a".repeat(64), Map.of("input", "b".repeat(64)), Map.of("input", Set.of(retainedTable)), retainedChannels));
        var positions = new StoreBackedSinkPositions(port);
        var storage = mock(StorageBindingStore.class);
        var preparationOfCache = bound.preparation();
        when(configuration.bindings()).thenReturn(storage);
        when(storage.cachePreparation()).thenReturn(Optional.of(preparationOfCache));
        when(configuration.configurationRevision()).thenReturn(1L);

        var position = new ChainPosition(new SourceOrder(1, 3), "direct-ack-before-handoff");
        var cursor = new ConsumerOffset(original.context().consumerId(), Map.of(), position,
                List.of(), null, 0L, Map.of(retainedTable, position), ConsumerProgressKind.DIRECT_SOURCE);
        var progress = mock(DirectChannelProgress.class);
        when(progress.cursor()).thenReturn(cursor);
        var channels = mock(DirectChannelStore.class);
        when(cache.directChannels(eq(BUSINESS), any())).thenReturn(channels);
        when(channels.load(original.context())).thenAnswer(call -> {
            when(configuration.configurationRevision()).thenReturn(2L);
            if (change.equals("binding-changed-during-read")) {
                var sharedNotes = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(scope, physical), 1);
                var shared = new ConnectorRunBindings.Binding("input", PipelineNode.Purpose.CAPTURE, source.connector(),
                        "1.0", "a".repeat(64), sharedNotes, preparation.captureId(), preparation.chainId());
                when(bindings.load(scope)).thenReturn(Optional.of(
                        new ConnectorRunBindings(scope, 2, List.of(shared), null)));
            }
            return progress;
        });

        if (retainedChannels.isEmpty() || change.endsWith("selection-changed") || change.endsWith("source-changed")) {
            assertThatThrownBy(() -> positions.apply("flow")).isInstanceOfSatisfying(TapstateException.class,
                    failure -> {
                        assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED);
                        assertThat(failure.args()).isEmpty();
                        assertThat(failure.getCause()).isNull();
                    });
            verify(cache, never()).directChannels(any(), any());
            verify(cache, never()).observationCursor(any(), any(), any());
            return;
        }
        if (change.equals("binding-changed-during-read")) {
            assertThatThrownBy(() -> positions.apply("flow")).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
        } else {
            assertThat(positions.apply("flow")).containsExactly(entry("orders", "direct-ack-before-handoff"));
        }
        verify(channels).load(original.context());
        verify(cache, never()).observationCursor(any(), any(), any());
    }

    @Test void aBindingOrScopeChangeDuringTheReadCannotRetargetTheOriginalObservation() {
        when(consumers.observationCursor(topology(2).consumers().getFirst().context())).thenAnswer(call -> {
            when(mappings.read("flow")).thenReturn(Optional.of(new PipelineStateMapping("flow",3,PipelineStateMapping.Phase.ACTIVE,null)));
            return Optional.empty();
        });
        assertThatThrownBy(() -> new StoreBackedSinkPositions(port).apply("flow")).isInstanceOf(TapstateException.class);verifyNoInteractions(meta);
    }
    @Test void aSourceWithDifferentCoordinatesCannotUseTheOldCanonicalAssertionAsAnAlias() {
        var changed=new SourceResource(source.id(),null,source.connector(),Map.of("host","other.invalid"),source.mode(),source.tables(),source.srs(),null);
        memory.artifacts().save(changed);
        assertThatThrownBy(() -> new StoreBackedSinkPositions(port).apply("flow")).isInstanceOf(TapstateException.class);verifyNoInteractions(meta);
    }
    @Test void aNativeDirectScopeDoesNotReadAnotherPipelinesSharedHistoryAsItsOwnProgress() {
        var direct=new PipelineResource("flow",null,List.of(SourceRef.spec("input",false)),null,null,null,null,null);
        memory.artifacts().save(direct);String channel=SourceCaptureResolution.forPipeline(direct,source,model).orElseThrow().chainId().value();
        assertThat(new StoreBackedPipelineChains(port).progressChainsOf("flow")).containsExactly(channel);
        verifyNoInteractions(captures,consumers,meta);
    }
    @Test void aSnapshotOnlyPipelineDoesNotRequireASharedConsumerForItsFinalObservation() {
        var snapshot = new PipelineResource("flow", null, List.of(SourceRef.spec("input", true)),
                null, null, null, new Settings(null, null, null, null, ReadMode.SNAPSHOT_ONLY, null), null);
        memory.artifacts().save(snapshot);
        String channel = SourceCaptureResolution.forPipeline(snapshot, source, model).orElseThrow().chainId().value();
        doReturn(Optional.empty()).when(meta).read(channel);
        assertThat(new StoreBackedSinkPositions(port).apply("flow")).isEmpty();
        verify(port, never()).sinkObservationOffset(any(), any(), any());
        verifyNoInteractions(captures, consumers, chains);
    }
    @Test void missingKnownConfigurationControlCannotEraseTheObservedProgress() {
        when(captures.read(BUSINESS,preparation.captureId())).thenReturn(Optional.empty());
        when(claims.read(any())).thenReturn(Optional.of(mock(WorkloadClaimReading.class)));
        assertThatThrownBy(() -> new StoreBackedSinkPositions(port).apply("flow")).isInstanceOf(TapstateException.class);
    }
    @Test void aKnownRootAlsoRequiresItsConfigurationControlWhenItsCaptureClaimWasLost() {
        when(captures.read(BUSINESS,preparation.captureId())).thenReturn(Optional.empty());
        when(chains.load(canonical)).thenReturn(Optional.of(mock(SrsChainState.class)));
        assertThatThrownBy(() -> new StoreBackedSinkPositions(port).apply("flow")).isInstanceOf(TapstateException.class);verifyNoInteractions(meta);
    }
    @Test void beforeTheFirstCaptureNoPositionIsInventedOrControlCreated() {
        when(captures.read(BUSINESS,preparation.captureId())).thenReturn(Optional.empty());
        assertThat(new StoreBackedSinkPositions(port).apply("flow")).isEmpty();verifyNoInteractions(meta);
        verify(captures,never()).issueFirstCreate(any());verify(claims,never()).acquire(any(),any(),anyLong(),any());
    }
    @Test void aNeverStartedChainIsStillListedWithEmptyPositionsAndNoMetadataRead() {
        when(captures.read(BUSINESS,preparation.captureId())).thenReturn(Optional.empty());
        assertEmptyPosition(canonical);
    }
    @Test void anUnattachedPipelineListsTheTrustedPhysicalDescriptorWithoutBorrowingAnotherReadersProgress() {
        when(consumers.attached(physical)).thenReturn(new SrsConsumerTopology(BUSINESS,physical,0,List.of()));
        assertEmptyPosition(physical);
    }
    private void assertEmptyPosition(String chain) {
        var service=new io.tapstate.control.core.PipelinePositionService(new StoreBackedPipelineChains(port),meta,memory.artifacts(),
                new io.tapstate.control.core.LivePipelines(memory.desired(),memory.state()),mock(io.tapstate.control.core.AuditGate.class));
        assertThat(service.read("flow").chains()).containsExactly(new io.tapstate.control.core.PipelinePosition.Chain(
                chain,"input",List.of("orders"),null,null,null,List.of()));
        verifyNoInteractions(meta);verify(captures,never()).issueFirstCreate(any());
    }
    @Test void aChangeAfterResolutionCannotReturnTheNextGenerationsAck() {
        var context = topology(2).consumers().getFirst().context();
        var offset = consumers.observationCursor(context);
        when(consumers.observationCursor(context)).thenAnswer(call -> {
            when(mappings.read("flow")).thenReturn(Optional.of(new PipelineStateMapping("flow",3,PipelineStateMapping.Phase.ACTIVE,null)));
            return offset;
        });
        assertThatThrownBy(() -> new StoreBackedSinkPositions(port).apply("flow")).isInstanceOf(TapstateException.class);
    }
    @Test void positionAndStartPlanningKeepTheScopeUntilAllProgressReadsFinish() {
        var service=new io.tapstate.control.core.PipelinePositionService(new StoreBackedPipelineChains(port),meta,memory.artifacts(),
                new io.tapstate.control.core.LivePipelines(memory.desired(),memory.state()),mock(io.tapstate.control.core.AuditGate.class));
        changeDuringMeta();assertThatThrownBy(() -> service.read("flow")).isInstanceOf(TapstateException.class);
        when(mappings.read("flow")).thenReturn(Optional.of(new PipelineStateMapping("flow",2,PipelineStateMapping.Phase.ACTIVE,null)));
        var planner=new io.tapstate.control.core.StartPlanner(new StoreBackedPipelineChains(port),meta,ignored -> List.of());
        assertThatThrownBy(() -> planner.plan(pipeline,Optional.empty(),io.tapstate.control.core.StartIntent.START)).isInstanceOf(TapstateException.class);
    }
    private void changeDuringMeta() {
        var previous=meta.read(physical);
        when(meta.read(physical)).thenAnswer(call -> {
            when(mappings.read("flow")).thenReturn(Optional.of(new PipelineStateMapping("flow",3,PipelineStateMapping.Phase.ACTIVE,null)));
            return previous;
        });
    }
}
