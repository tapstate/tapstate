package io.tapstate.app;

import io.tapstate.adapters.mongostore.*;
import io.tapstate.adapters.pdk.ConnectorNoteOrigin;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.*;
import io.tapstate.core.model.*;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.model.canonical.SourceCaptureIdentity;
import io.tapstate.spi.store.*;
import java.time.Instant;
import java.util.*;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class SharedSrsRecoveryInspectorTest {
    private static final CacheBusinessScope BUSINESS=new CacheBusinessScope("cluster",1,"cache");
    private static final WorkloadOwner OWNER=new WorkloadOwner("node","boot");
    private static final WorkloadClaimFence NODE=new WorkloadClaimFence(new WorkloadClaimKey("cluster",WorkloadClaimType.NODE_SESSION,"node"),OWNER,1,0,1);
    private final MongoConfigurationDomain configuration=mock(MongoConfigurationDomain.class);
    private final MongoCacheDomain cache=mock(MongoCacheDomain.class);
    private final InMemoryStorePort store=new InMemoryStorePort();
    private final ArtifactStore artifacts=mock(ArtifactStore.class,org.mockito.AdditionalAnswers.delegatesTo(store.artifacts()));
    private final CaptureStatePreparations captures=mock(CaptureStatePreparations.class);
    private final PipelineStateMappings mappings=mock(PipelineStateMappings.class);
    private final PipelineStatePreparations preparations=mock(PipelineStatePreparations.class);
    private final PipelineIntentStore intents=mock(PipelineIntentStore.class);
    private final RequiredNoteStore notes=mock(RequiredNoteStore.class);
    private final SrsConsumerStore consumers=mock(SrsConsumerStore.class);
    private final Map<String,StateStore> states=new HashMap<>();
    private final SourceResource input=new SourceResource("input",null,"mongo",Map.of("host","original.invalid"),SourceMode.CDC,List.of(TableRef.literal("orders")),null,null);
    private final SourceResource target=new SourceResource("target",null,"mongo",Map.of("host","target.invalid"),null,null,null,null);
    private final String canonical=SourceCaptureIdentity.resolve(input.connector(),input.config(),null);
    private final CapturePreparation previous=new CapturePreparation(BUSINESS,CapturePreparation.Mode.SHARED_SRS,canonical,
            SourceCaptureIdentity.sharedCapture(canonical),SourceCaptureIdentity.physical(input.connector(),input.config()),UUID.randomUUID().toString());
    private final StorageRecoveryCommands.Selection selection=new StorageRecoveryCommands.Selection(StorageRecoveryCommands.Extent.SHARED_SRS,Set.of(),canonical,canonical);
    private final SharedSrsRecoverySnapshot snapshot;
    private final io.tapstate.adapters.pdk.ConnectorProvisioner connectors = mock(io.tapstate.adapters.pdk.ConnectorProvisioner.class);
    private final SharedSrsRecoveryInspector inspector;

    SharedSrsRecoveryInspectorTest() {
        store.artifacts().saveAll(List.of(input,target,pipeline("a"),pipeline("b"),pipeline("c")));
        when(artifacts.managedDefaultSourceId()).thenReturn(Optional.of("target"));when(configuration.artifacts()).thenReturn(artifacts);
        when(configuration.capturePreparations()).thenReturn(captures);when(configuration.pipelineStates()).thenReturn(mappings);
        when(configuration.preparations()).thenReturn(preparations);when(configuration.intents()).thenReturn(intents);
        when(configuration.requiredNotes()).thenReturn(notes);when(notes.guardedBy(any())).thenReturn(notes);
        var token=new RequiredNoteScope(new RequiredNoteOwner(1,"pdk.chain."+canonical,RequiredNoteOwner.Kind.CHAIN,canonical,0),1);
        when(notes.open(token.owner())).thenReturn(token);
        when(notes.origin(token)).thenReturn(ConnectorNoteOrigin.capture(input.connector(),"a".repeat(64),input.config()));
        when(connectors.resolve(input.connector())).thenReturn(new io.tapstate.adapters.pdk.ConnectorRef(
                List.of(), "fixture.Connector", "1.0", null, null, "a".repeat(64), false));
        when(configuration.configurationRevision()).thenReturn(10L);when(captures.read(BUSINESS,previous.captureId())).thenReturn(Optional.of(previous));
        when(cache.srs(eq(BUSINESS),any())).thenReturn(new SrsStores(mock(SrsChainStore.class),mock(SrsModelStore.class),mock(SrsLogStore.class),consumers));
        var members=new ArrayList<SrsConsumerMembership>();var pipelines=new TreeMap<String,SharedSrsRecoverySnapshot.Pipeline>();
        for(String id:List.of("a","b")) {
            var scope=new PipelineIntentScope("cluster",1,"cache",id,1);
            var fence=new WorkloadClaimFence(new WorkloadClaimKey("cluster",WorkloadClaimType.PIPELINE_ACTUATION,id),OWNER,1,1,1);
            pipelines.put(id,new SharedSrsRecoverySnapshot.Pipeline(scope,fence));
            members.add(new SrsConsumerMembership(new SrsConsumerContext(new SrsConsumerKey(canonical,id,"input"),1),1,false,Set.of("orders"),fence));
            when(mappings.read(id)).thenReturn(Optional.of(new PipelineStateMapping(id,1,PipelineStateMapping.Phase.ACTIVE,null)));
            when(preparations.read(id)).thenReturn(Optional.of(new PipelinePreparation(id,1,PipelinePreparation.Phase.COMPLETE,scope,UUID.randomUUID().toString(),NODE)));
            desired(id,PipelineState.STOPPED,false,null);
            var state=mock(StateStore.class);states.put(id,state);when(cache.pipelineStates(scope)).thenReturn(state);
            when(state.read(id)).thenReturn(Optional.of(new CheckpointDoc(id,StateJson.of(PipelineState.STOPPED),10,Instant.EPOCH)));
        }
        snapshot=new SharedSrsRecoverySnapshot(previous,new WorkloadClaimFence(new WorkloadClaimKey("cluster",WorkloadClaimType.CAPTURE,previous.captureId()),OWNER,1,0,1),
                "b".repeat(64),members,pipelines);
        when(consumers.inspectSharedRecovery(previous)).thenReturn(snapshot);
        inspector=new SharedSrsRecoveryInspector(configuration,cache,BUSINESS,() -> {},connectors);
    }
    private PipelineResource pipeline(String id) { return pipeline(id, Map.of()); }
    private PipelineResource pipeline(String id, Map<String, Object> nodeConfig) {
        return new PipelineResource(id,null,List.of(new SourceRef.Spec("input",true,nodeConfig)),null,
                new ViewBlock.Inline("view-"+id,FromRef.literal("orders"),"id",null,WriteMode.UPSERT,OnFullLoad.APPEND),null,null,null);
    }
    private void desired(String id,PipelineState desired,boolean reassemble,Long epoch) {
        var scope=new PipelineIntentScope("cluster",1,"cache",id,1);
        when(intents.load(id)).thenReturn(Optional.of(new PipelineIntentSnapshot(scope,2,
                new DesiredState(id,desired,CanonicalHash.of(pipeline(id)),false,null,reassemble,epoch))));
    }

    @Test void actualMembershipIncludesStoppedConsumersAndExcludesAnUnrelatedAuthoredPipeline() {
        var result=inspector.inspect(selection);
        assertThat(result.sharedSrs()).isSameAs(snapshot);assertThat(result.affectedPipelineIds()).containsExactly("a","b");
        assertThat(result.definitionHashes()).containsOnlyKeys("a","b","input","target");
        verify(mappings,never()).read("c");verifyNoInteractionsExceptRead();
    }
    @Test void aReaderOnAnOlderCoordinateMustBeAbleToJoinTheActualSourceCapture() {
        var destination = PipelineSourceConfig.chain(SourceRef.bare(input.id()), input);
        var capture = SourceCaptureIdentity.sharedCapture(destination);
        var active = new io.tapstate.adapters.pdk.ConnectorRef(List.of(), "fixture.Connector", "2.0", null,
                null, "c".repeat(64), false);
        when(connectors.resolve(input.connector())).thenReturn(active);
        when(captures.inspectSharedOrigin(eq(BUSINESS), eq("input"), eq(CanonicalHash.of(input)), anyString(), anyString()))
                .thenReturn(Optional.of(ConnectorNoteOrigin.capture(input.connector(), active.contentHash(), input.config())));
        var approved = inspector.inspect(selection);
        when(captures.inspectSharedOrigin(eq(BUSINESS), eq("input"), eq(CanonicalHash.of(input)), anyString(), anyString()))
                .thenReturn(Optional.of(ConnectorNoteOrigin.capture(input.connector(), "b".repeat(64), input.config())));
        assertThatThrownBy(() -> inspector.inspect(selection)).isInstanceOfSatisfying(TapstateException.class, error -> {
            assertThat(error.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT);
            assertThat(error.args()).containsEntry("capture", capture);
        });
        assertThatThrownBy(() -> inspector.requireConfiguration(approved, true))
                .isInstanceOfSatisfying(TapstateException.class, error ->
                        assertThat(error.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
        verifyNoInteractionsExceptRead();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"selected", "direct", "unused", "snapshot", "finite", "finite-compatible", "unresolved", "wildcard", "partial",
            "wildcard-remaining", "wildcard-unused", "wildcard-other", "wildcard-edited", "wildcard-stale"})
    void onlySelectedSharedInputsMustBeAbleToResubscribeAfterPipelineClear(String mode) {
        var second = new SourceResource("second", null, input.connector(), Map.of("host", "second.invalid"),
                input.mode(), switch (mode) {
                    case "wildcard-remaining" -> List.of(TableRef.regex("orders|quiet"));
                    case "wildcard", "wildcard-unused", "wildcard-other", "wildcard-edited", "wildcard-stale" -> List.of(TableRef.regex(".*"));
                    case "partial" -> List.of(TableRef.literal("quiet"), TableRef.regex("ord.*"));
                    default -> List.of(TableRef.literal(mode.equals("unused") ? "quiet" : "orders"));
                }, null, null);
        var node = new SourceRef.Spec("second", !mode.equals("direct"),
                mode.equals("finite-compatible") ? Map.of() : Map.of("preImage", false));
        var reader = new PipelineResource("a", null, List.of(pipeline("a").sources().getFirst(), node),
                null, pipeline("a").view(), null, mode.equals("snapshot")
                        ? new Settings(null, null, null, null, ReadMode.SNAPSHOT_ONLY, null) : null, null);
        if (mode.startsWith("finite")) {
            var child = new Embed("items", Map.of("id", "id"), EmbedAs.ARRAY, "items", List.of("id"), null, null, true, List.of());
            var root = new NestRoot("orders", List.of("id"), null, false, List.of(child));
            var from = FromClause.aliases(Map.of("orders", FromRef.literal("input.orders"), "items", FromRef.literal("second.orders")));
            reader = new PipelineResource("a", null, reader.sources(),
                    List.of(Step.inline("assembled", from, new TransformBody.Nest(null, null, null, null, root), null)),
                    new ViewBlock.Inline("view-a", FromRef.literal("assembled"), "id", null, WriteMode.UPSERT, OnFullLoad.APPEND),
                    null, new Settings(null, null, null, null, ReadMode.SNAPSHOT_ONLY, null), null);
        }
        store.artifacts().saveAll(List.of(second, reader));
        var schemas = mock(SchemaStore.class);
        when(cache.schemas(eq(BUSINESS), any())).thenReturn(schemas);
        if (mode.equals("unresolved") || mode.startsWith("wildcard-") && !mode.equals("wildcard-stale")) {
            String discovered = mode.equals("wildcard-remaining") ? "quiet" : "changed";
            when(schemas.get("second")).thenReturn(Optional.of(new DiscoveredSourceModel("second", input.connector(), 1,
                    new SourceModel(List.of(new SourceTable(discovered, List.of(new SourceField("id", "INT")), List.of("id"), List.of()))))));
        }
        if (mode.startsWith("wildcard") || mode.equals("partial")) {
            var scope = snapshot.pipelines().get("a").scope();
            var prior = Set.of("wildcard-edited", "wildcard-stale").contains(mode) ? new PipelineResource("a", null, reader.sources(), null,
                    new ViewBlock.Inline("view-a", FromRef.literal("second.changed"), "id", null,
                            WriteMode.UPSERT, OnFullLoad.APPEND), null, null, null) : reader;
            Set<String> previous = switch (mode) {
                case "wildcard-unused" -> Set.of();
                case "wildcard-other" -> Set.of("quiet");
                default -> Set.of("orders");
            };
            when(cache.retainedSourceRoutes(eq(scope), any())).thenReturn(PipelinePreparationInputs.of(scope, prior,
                    Map.of("input", input, "second", second), Map.of("input", Set.of("orders"), "second", previous)));
        }
        if (Set.of("selected", "finite", "unresolved", "wildcard", "partial", "wildcard-remaining").contains(mode)) {
            assertThatThrownBy(() -> inspector.inspect(selection)).isInstanceOfSatisfying(TapstateException.class, error -> {
                assertThat(error.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT);
                assertThat(error.args()).containsEntry("source", "second").containsEntry("pipelines", "a");
            });
            assertThatThrownBy(() -> inspector.manifest(selection, snapshot, 10L))
                    .isInstanceOfSatisfying(TapstateException.class, error ->
                            assertThat(error.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
        } else if (mode.equals("wildcard-stale")) {
            assertThatThrownBy(() -> inspector.inspect(selection)).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(ThreeLayerStorePort.refused().code()));
        } else {
            var manifest = inspector.inspect(selection);
            clearInvocations(cache, connectors);
            inspector.requireConfiguration(manifest);
            verifyNoInteractions(cache, connectors);
        }
        verifyNoInteractionsExceptRead();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"prior", "distinct", "same"})
    void returningInputsMustAgreeWithOneReservationAcrossIncarnations(String mode) {
        var key = new Srs("other-key", null, null, null, true);
        var second = new SourceResource("second", null, "mongo", Map.of("host", "two.invalid", "preImage", true),
                input.mode(), input.tables(), key, null);
        var third = new SourceResource("third", null, "mongo", mode.equals("distinct")
                ? Map.of("host", "three.invalid", "preImage", true) : second.config(), input.mode(), input.tables(), key, null);
        var reader = new PipelineResource("a", null, List.of(pipeline("a").sources().getFirst(),
                new SourceRef.Spec("second", true, Map.of("preImage", true)), SourceRef.spec("third", true)),
                null, pipeline("a").view(), null, null, null);
        store.artifacts().saveAll(List.of(second, third, reader));
        when(cache.schemas(eq(BUSINESS), any())).thenReturn(mock(SchemaStore.class));
        var artifact = new io.tapstate.adapters.pdk.ConnectorRef(List.of(), "fixture.Connector", "1.0", null,
                "{\"configOptions\":{\"node\":{\"properties\":{\"preImage\":{\"type\":\"boolean\"}}}}}", "a".repeat(64), false);
        when(connectors.resolve("mongo")).thenReturn(artifact);
        String capture = SourceCaptureIdentity.sharedCapture(PipelineSourceConfig.chain(reader, second));
        if (mode.equals("prior")) {
            when(captures.inspectSharedOrigin(BUSINESS, "second", CanonicalHash.of(second), "a", CanonicalHash.of(reader)))
                    .thenThrow(new TapstateException(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT,
                            Map.of("source", "second", "capture", capture, "pipelines", "a"), null));
        }
        if (mode.equals("same")) {
            var approved = inspector.inspect(selection);
            inspector.requireConfiguration(approved, true);
        } else {
            assertThatThrownBy(() -> inspector.inspect(selection)).isInstanceOfSatisfying(TapstateException.class, failure -> {
                assertThat(failure.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT);
                assertThat(failure.args()).containsEntry("capture", capture);
            });
        }
        verifyNoInteractionsExceptRead();
    }

    @Test void configurationGuardDoesNotReadAnyCacheBusinessFacet() {
        var manifest=inspector.inspect(selection);clearInvocations(cache,consumers,states.get("a"),states.get("b"));
        inspector.requireConfiguration(manifest);verifyNoInteractions(cache,consumers,states.get("a"),states.get("b"));
        var changed=new SourceResource("target",null,"mongo",Map.of("host","changed.invalid"),null,null,null,null);
        store.artifacts().saveAll(List.of(changed));
        assertThatThrownBy(() -> inspector.requireConfiguration(manifest)).isInstanceOf(TapstateException.class);
        verifyNoInteractions(cache,consumers,states.get("a"),states.get("b"));
    }
    @Test void completionCanConsumeTheOriginalRunButNotANewUnconsumedStart() {
        when(states.get("b").read("b")).thenReturn(Optional.of(new CheckpointDoc("b",StateJson.of(PipelineState.COMPLETED),10,Instant.EPOCH)));
        desired("b",PipelineState.RUNNING,false,null);assertThatCode(() -> inspector.inspect(selection)).doesNotThrowAnyException();
        desired("b",PipelineState.RUNNING,true,9L);
        assertThatThrownBy(() -> inspector.inspect(selection)).isInstanceOf(TapstateException.class);
    }
    @Test void missingPrivateStateOrAChangedPreparationCannotDefaultToNew() {
        when(states.get("b").read("b")).thenReturn(Optional.empty());
        assertThatThrownBy(() -> inspector.inspect(selection)).isInstanceOf(TapstateException.class);
        when(states.get("b").read("b")).thenReturn(Optional.of(new CheckpointDoc("b","STOPPED",10,Instant.EPOCH)));
        when(mappings.read("b")).thenReturn(Optional.of(new PipelineStateMapping("b",2,PipelineStateMapping.Phase.ACTIVE,null)));
        assertThatThrownBy(() -> inspector.inspect(selection)).isInstanceOf(TapstateException.class);verifyNoInteractionsExceptRead();
    }
    @Test void aChangedSourceIdentityCannotReuseTheOriginalSharedNotes() {
        store.artifacts().saveAll(List.of(new SourceResource("input",null,"mongo",Map.of("host","other.invalid"),SourceMode.CDC,input.tables(),null,null)));
        assertThatThrownBy(() -> inspector.inspect(selection)).isInstanceOf(TapstateException.class);verifyNoInteractionsExceptRead();
    }
    @Test void aRevisionChangeDuringThePreviewCannotPublishAMixedDefinitionClosure() {
        when(configuration.configurationRevision()).thenReturn(10L,11L);
        assertThatThrownBy(() -> inspector.inspect(selection)).isInstanceOf(TapstateException.class);verifyNoInteractionsExceptRead();
    }
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void sharedRecoveryRequiresEveryConsumerToRetainTheEffectiveNodeSettings(boolean switchedToDirect) {
        var saved = switchedToDirect ? new SourceResource(input.id(), null, input.connector(),
                Map.of("host", "original.invalid", "preImage", true), input.mode(), input.tables(), null, null) : input;
        var options = Map.<String,Object>of("preImage", switchedToDirect);
        var localA = pipeline("a", options);
        var localB = pipeline("b", options);
        if (switchedToDirect) localB = new PipelineResource(localB.id(), null,
                List.of(new SourceRef.Spec("input", false, options)), null, localB.view(), null, null, null);
        store.artifacts().saveAll(List.of(saved, localA, localB));
        String chain = PipelineSourceConfig.chain(localA, saved);
        var prepared = new CapturePreparation(BUSINESS, CapturePreparation.Mode.SHARED_SRS, chain,
                SourceCaptureIdentity.sharedCapture(chain), PipelineSourceConfig.physical(localA, saved), UUID.randomUUID().toString());
        var members = snapshot.consumers().stream().map(member -> new SrsConsumerMembership(
                new SrsConsumerContext(new SrsConsumerKey(chain, member.context().key().pipelineId(), "input"), 1),
                member.revision(), false, member.tables(), member.commandFence())).toList();
        var observed = new SharedSrsRecoverySnapshot(prepared, new WorkloadClaimFence(
                new WorkloadClaimKey("cluster", WorkloadClaimType.CAPTURE, prepared.captureId()), OWNER, 1, 0, 1),
                snapshot.controlHash(), members, snapshot.pipelines());
        var selected = new StorageRecoveryCommands.Selection(StorageRecoveryCommands.Extent.SHARED_SRS, Set.of(), chain, chain);
        var token = new RequiredNoteScope(new RequiredNoteOwner(1, "pdk.chain." + chain, RequiredNoteOwner.Kind.CHAIN, chain, 0), 1);
        when(notes.open(token.owner())).thenReturn(token);
        var ref = new io.tapstate.adapters.pdk.ConnectorRef(List.of(), "fixture.Connector", "1.0", null,
                "{\"configOptions\":{\"node\":{\"properties\":{\"preImage\":{\"type\":\"boolean\"}}}}}", "a".repeat(64), false);
        when(notes.origin(token)).thenReturn(switchedToDirect
                ? ConnectorNoteOrigin.capturePipeline(saved.connector(), ref, saved.config(), Map.of())
                : ConnectorNoteOrigin.capture(input.connector(), ref.contentHash(), PipelineSourceConfig.settings(localA, input)));
        when(captures.read(BUSINESS, prepared.captureId())).thenReturn(Optional.of(prepared));
        when(consumers.inspectSharedRecovery(prepared)).thenReturn(observed);
        when(connectors.resolve(saved.connector(), ref.contentHash())).thenReturn(ref);
        when(connectors.resolve(saved.connector())).thenReturn(ref);
        if (!switchedToDirect) {
            assertThatThrownBy(() -> inspector.inspect(selected)).isInstanceOfSatisfying(TapstateException.class, failure ->
                    assertThat(failure.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
            verifyNoInteractionsExceptRead();
            var second = new SourceResource("second", null, input.connector(), Map.of("host", "second.invalid"),
                    input.mode(), List.of(TableRef.literal("orders")), null, null);
            store.artifacts().save(second);
            for (var reader : List.of(localA, localB)) {
                store.artifacts().save(new PipelineResource(reader.id(), null,
                        List.of(reader.sourceReference("input"), SourceRef.spec("second", false)), null,
                        new ViewBlock.Inline("view-" + reader.id(), FromRef.literal("second.orders"), "id",
                                null, WriteMode.UPSERT, OnFullLoad.APPEND), null, null, null));
            }
            var unused = inspector.inspect(selected);
            assertThat(unused.sharedSrs().consumers()).containsExactlyInAnyOrderElementsOf(members);
            inspector.requireConfiguration(unused, true);
            store.artifacts().saveAll(List.of(
                    new PipelineResource("a", null, List.of(new SourceRef.Spec("input", false, options)),
                            null, localA.view(), null, null, null),
                    new PipelineResource("b", null, List.of(new SourceRef.Spec("input", false, options)),
                            null, localB.view(), null, null, null)));
        } else {
            var old = new io.tapstate.adapters.pdk.ConnectorRef(List.of(), "fixture.Connector", "1.0", null,
                    ref.spec().replace("boolean", "string"), ref.contentHash(), false);
            var prior = ConnectorNoteOrigin.capturePipeline(saved.connector(), old, saved.config(), Map.of());
            assertThat(ConnectorNoteOrigin.sourcePreImageMatches(prior, ref, saved.config(), options)).isFalse();
            when(notes.origin(token)).thenReturn(prior);
            assertThatThrownBy(() -> inspector.inspect(selected)).isInstanceOfSatisfying(TapstateException.class, failure ->
                    assertThat(failure.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
            verifyNoInteractionsExceptRead();
            store.artifacts().saveAll(List.of(pipeline("a"),pipeline("b")));
            assertThatThrownBy(() -> inspector.inspect(selected)).isInstanceOfSatisfying(TapstateException.class, failure ->
                    assertThat(failure.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
            store.artifacts().saveAll(List.of(localA,localB));
            when(notes.origin(token)).thenReturn(ConnectorNoteOrigin.capturePipeline(saved.connector(), ref, saved.config(), Map.of()));
        }
        var manifest = inspector.inspect(selected);
        clearInvocations(connectors);
        inspector.requireConfiguration(manifest);
        verifyNoInteractions(connectors);
        if (switchedToDirect) {
            inspector.requireConfiguration(manifest, true);
            verify(connectors, atLeastOnce()).resolve(saved.connector(), ref.contentHash());
            verify(connectors).resolve(saved.connector());
        } else {
            inspector.requireConfiguration(manifest, true);
            store.artifacts().saveAll(List.of(localA,localB));
            assertThatThrownBy(() -> inspector.requireConfiguration(manifest, true))
                    .isInstanceOfSatisfying(TapstateException.class, failure ->
                            assertThat(failure.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
        }
        assertThat(manifest.affectedPipelineIds()).containsExactly("a", "b");
        assertThat(manifest.definitionHashes()).containsEntry("input", CanonicalHash.of(saved));
        assertThat(input.config()).doesNotContainKey("preImage");
        store.artifacts().save(pipeline("b", Map.of("preImage", !switchedToDirect)));
        assertThatThrownBy(() -> inspector.inspect(selected)).isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> inspector.requireConfiguration(manifest)).isInstanceOf(TapstateException.class);
        verifyNoInteractionsExceptRead();
    }

    private void verifyNoInteractionsExceptRead() {
        verify(notes,never()).initialize(any());verify(notes,never()).prepareOrigin(any(),any());verify(captures,never()).issueFirstCreate(any());
    }
}
