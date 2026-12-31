package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.pdk.*;
import io.tapstate.control.core.ControlError;
import io.tapstate.core.common.*;
import io.tapstate.core.lifecycle.*;
import io.tapstate.core.model.*;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class PipelineRecoveryInspectorTest {
    private static final CacheAuthScope AUTH=new CacheAuthScope("cluster",1,StorageBinding.Mode.OP,"new-cache",2);
    private static final PipelineIntentScope SCOPE=new PipelineIntentScope("cluster",1,"new-cache","flow",2);
    private static final StorageRecoveryCommands.Selection SELECT=new StorageRecoveryCommands.Selection(StorageRecoveryCommands.Extent.PIPELINE,Set.of("flow"));
    private final MongoConfigurationDomain configuration=mock(MongoConfigurationDomain.class);
    private final CacheRecoveryStore recoveries=mock(CacheRecoveryStore.class);
    private final PipelineStatePreparations preparations=mock(PipelineStatePreparations.class);
    private final PipelineIntentStore intents=mock(PipelineIntentStore.class);
    private final StorageBindingStore bindings=mock(StorageBindingStore.class);
    private final InMemoryStorePort store=new InMemoryStorePort();
    private final Map<String,String> hashes=new HashMap<>(Map.of("mysql","a".repeat(64),"postgres","b".repeat(64)));
    private final Map<String,Set<String>> functions=new HashMap<>(Map.of("mysql",Set.of("batch_read_function","stream_read_function"),"postgres",Set.of("write_record_function","clear_table_function")));
    private final ConnectorProvisioner connectors;
    private final PipelineRecoveryInspector inspector;
    private SourceModel actualModel;
    private int probes;
    private final List<io.tapstate.spi.store.ConnectionConfig> probedSources = new ArrayList<>();
    PipelineRecoveryInspectorTest() {
        when(configuration.cacheRecoveries()).thenReturn(recoveries);when(configuration.preparations()).thenReturn(preparations);
        when(configuration.bindings()).thenReturn(bindings);when(configuration.intents()).thenReturn(intents);
        when(intents.connectorBindings()).thenReturn(mock(ConnectorBindingStore.class));
        when(configuration.capturePreparations()).thenReturn(mock(CaptureStatePreparations.class));
        when(bindings.cachePreparation()).thenReturn(Optional.of(new CachePreparation("auth",AUTH)));
        when(recoveries.read("flow")).thenReturn(Optional.of(new PipelineCacheRecovery(UUID.randomUUID().toString(),new PipelineIntentScope("cluster",1,"old-cache","flow",1),SCOPE)));
        when(preparations.read("flow")).thenReturn(Optional.of(new PipelinePreparation("flow",2,PipelinePreparation.Phase.UNASSIGNED,null,null,null)));
        var source=new SourceResource("src",null,"mysql",Map.of("host","source.invalid"),SourceMode.CDC,List.of(TableRef.literal("orders")),null,null);
        var target=new SourceResource("target",null,"postgres",Map.of("host","target.invalid"),null,null,null,null);
        store.artifacts().saveAll(List.of(source,target,pipeline(OnFullLoad.CLEAR,null)));model("id");
        connectors=id -> new ConnectorRef(List.of(),"fixture.Connector","2.0.8",null,
                "{\"configOptions\":{\"node\":{\"properties\":{\"preImage\":{\"type\":\"boolean\"}}}}}",hashes.get(id),false);
        inspector=new PipelineRecoveryInspector(configuration,store,connectors,(id,hash) -> {
            assertThat(hash).isEqualTo(hashes.get(id));return new ConnectorCapabilities(functions.get(id));
        },(item,hash) -> {probes++;probedSources.add(item);return actualModel==null?store.schemas().get(item.id()).orElseThrow().model():actualModel;},() -> {});
    }
    private PipelineResource pipeline(OnFullLoad policy,ReadMode mode) {
        return new PipelineResource("flow",null,List.of(SourceRef.spec("src",true)),null,null,
                new ServeBlock.Inline("serve",FromRef.literal("orders"),List.of(new SyncElement("sync","target",null,null,null,policy)),null,null),
                mode==null?null:new Settings(null,null,null,null,mode,null),null);
    }
    private void model(String name) {
        store.schemas().save(new DiscoveredSourceModel("src","mysql",1,new SourceModel(List.of(new SourceTable("orders",
                List.of(new SourceField(name,"BIGINT",TapstateType.INT64)),List.of(name),List.of())))));
    }
    private void stopped() {
        var pipeline=(PipelineResource)store.artifacts().get("flow").orElseThrow();
        when(intents.load("flow")).thenReturn(Optional.of(new PipelineIntentSnapshot(SCOPE,2,new DesiredState("flow",PipelineState.STOPPED,
                CanonicalHash.of(pipeline),false,null,false,null))));
    }
    @Test void previewFixesTheSelectionArtifactAndModelWithoutPreparingOrWriting() {
        stopped();var before=store.artifacts().list();var result=inspector.inspect(AUTH,SELECT);
        assertThat(result.manifest().affectedPipelineIds()).containsExactly("flow");
        assertThat(result.manifest().definitionHashes()).containsOnlyKeys("flow","src","target");
        assertThat(result.targets()).containsExactly(new PipelineRecoveryInspector.Target("sync","target",OnFullLoad.CLEAR));
        assertThat(result.inputs().selectedTables()).containsEntry("src",Set.of("orders"));
        assertThat(result.privateContexts()).containsKeys("pdk.state.flow.capture.src","pdk.state.flow.sync.sync");
        assertThat(store.artifacts().list()).isEqualTo(before);
        verify(recoveries,never()).stageCluster(any());verify(recoveries,never()).authorizeFull(any(),anyString());
        verifyNoInteractionsExceptReads();
        model("changed");assertThat(inspector.inspect(AUTH,SELECT).manifest().dependencyHash()).isNotEqualTo(result.manifest().dependencyHash());
    }
    @Test void missingFullReadOrTargetClearCapabilityRefusesBeforeAnyGrant() {
        stopped();functions.put("mysql",Set.of("stream_read_function"));
        assertThatThrownBy(() -> inspector.inspect(AUTH,SELECT)).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(ConnectorError.CAPABILITY_MISSING));
        functions.put("mysql",Set.of("batch_read_function","stream_read_function"));functions.put("postgres",Set.of("write_record_function"));
        assertThatThrownBy(() -> inspector.inspect(AUTH,SELECT)).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(ConnectorError.CAPABILITY_MISSING));
        verify(recoveries,never()).authorizeFull(any(),anyString());
    }
    @Test void aViewRecoveryPreflightUsesItsDeclaredFullLoadPolicyAndRequiredCapability() {
        var view = new ViewBlock.Inline("view", FromRef.literal("orders"), "id", null, WriteMode.UPSERT, OnFullLoad.CLEAR);
        store.artifacts().saveAll(List.of(new PipelineResource("flow", null, List.of(SourceRef.spec("src", true)),
                null, view, null, null, null)));
        stopped();
        var artifacts = mock(ArtifactStore.class, org.mockito.AdditionalAnswers.delegatesTo(store.artifacts()));
        when(artifacts.managedDefaultSourceId()).thenReturn(Optional.of("target"));
        var wrapped = spy(store); doReturn(artifacts).when(wrapped).artifacts();
        ConnectorProvisioner connectors = id -> new ConnectorRef(List.of(), "fixture.Connector", "2.0.8", null, null, hashes.get(id), false);
        var reader = new PipelineRecoveryInspector(configuration, wrapped, connectors,
                (id, hash) -> new ConnectorCapabilities(functions.get(id)),
                (source, hash) -> store.schemas().get(source.id()).orElseThrow().model(), () -> {});
        assertThat(reader.inspect(AUTH, SELECT).targets())
                .containsExactly(new PipelineRecoveryInspector.Target("view", "target", OnFullLoad.CLEAR));
        functions.put("postgres", Set.of("write_record_function"));
        assertThatThrownBy(() -> reader.inspect(AUTH, SELECT)).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(ConnectorError.CAPABILITY_MISSING));
        verify(recoveries, never()).authorizeFull(any(), anyString());
    }
    @Test void cdcOnlyAnotherScopeAndMultiplePipelineSelectionsCannotAuthorizeAFull() {
        store.artifacts().saveAll(List.of(pipeline(OnFullLoad.APPEND,ReadMode.CDC_ONLY)));stopped();
        assertThatThrownBy(() -> inspector.inspect(AUTH,SELECT)).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(ControlError.MALFORMED_REQUEST));
        assertThatThrownBy(() -> inspector.inspect(new CacheAuthScope("cluster",1,StorageBinding.Mode.OP,"old-cache",1),SELECT)).isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> inspector.inspect(AUTH,new StorageRecoveryCommands.Selection(StorageRecoveryCommands.Extent.PIPELINE,Set.of("flow","other"))))
                .isInstanceOf(TapstateException.class);
    }
    @Test void anotherRegisteredArtifactChangesTheConfirmationEvenWithTheSameSourceDefinition() {
        stopped();var original=inspector.inspect(AUTH,SELECT);hashes.put("mysql","c".repeat(64));
        assertThat(inspector.inspect(AUTH,SELECT).manifest().dependencyHash()).isNotEqualTo(original.manifest().dependencyHash());
    }
    @Test void aContinuationCanInspectPreparedStateButCannotCreateAnotherPreflight() {
        stopped();var initial=inspector.inspect(AUTH,SELECT);
        var node=new WorkloadClaimFence(new WorkloadClaimKey("cluster",WorkloadClaimType.NODE_SESSION,"node"),new WorkloadOwner("node","boot"),1,0,1);
        when(preparations.read("flow")).thenReturn(Optional.of(new PipelinePreparation("flow",2,PipelinePreparation.Phase.COMPLETE,SCOPE,UUID.randomUUID().toString(),node)));
        when(intents.load("flow")).thenReturn(Optional.of(new PipelineIntentSnapshot(SCOPE,3,new DesiredState("flow",PipelineState.RUNNING,
                initial.inputs().pipelineHash(),false,null,false,null))));
        assertThatThrownBy(() -> inspector.inspect(AUTH,SELECT)).isInstanceOf(TapstateException.class);
        assertThat(inspector.inspectContinuation(AUTH,SELECT).manifest().dependencyHash()).isEqualTo(initial.manifest().dependencyHash());
    }
    @Test void liveStructureMismatchRefusesWhileTransactionRechecksNeverProbeOrSave() {
        stopped();var cached=store.schemas().get("src").orElseThrow();var before=inspector.inspect(AUTH,SELECT);assertThat(probes).isEqualTo(1);
        actualModel=new SourceModel(List.of(new SourceTable("orders",List.of(new SourceField("different","BIGINT",TapstateType.INT64)),List.of("different"),List.of())));
        assertThat(inspector.inspectCurrent(AUTH,SELECT).manifest().dependencyHash()).isEqualTo(before.manifest().dependencyHash());
        assertThat(probes).isEqualTo(1);
        assertThatThrownBy(() -> inspector.inspect(AUTH,SELECT)).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(ActuationError.SOURCE_SCHEMA_NOT_DISCOVERED));
        assertThat(store.schemas().get("src")).contains(cached);verifyNoInteractionsExceptReads();
    }
    @Test void fullRecoveryReusesTheSourceOriginWithOrWithoutRepeatedPreImage() {
        var source = new SourceResource("src", null, "mysql", Map.of("host", "source.invalid", "preImage", true),
                SourceMode.CDC, List.of(TableRef.literal("orders")), null, null);
        store.artifacts().save(source);
        var ref = new ConnectorRef(List.of(), "fixture.Connector", "2.0.8", null,
                "{\"configOptions\":{\"node\":{\"properties\":{\"preImage\":{\"type\":\"boolean\"}}}}}", hashes.get("mysql"), false);
        var origin = ConnectorNoteOrigin.capturePipeline("mysql", ref, source.config(), Map.of());
        when(configuration.capturePreparations().inspectSharedOrigin(any(), anyString(), anyString(), anyString(), anyString()))
                .thenReturn(Optional.of(origin));
        for (var options : List.of(Map.<String, Object>of(), Map.<String, Object>of("preImage", true))) {
            sharedReader(options);
            var inspected = inspector.inspect(AUTH, SELECT);
            var local = inspected.nodeConfigs().get("pdk.state.flow.capture.src");
            // Direct routing later opens the private origin with the unchanged authored options.
            assertThat(local).isEqualTo(options);
            var pin = ConnectorNoteOrigin.capturePipeline("mysql", ref, source.config(), local);
            assertThat(ConnectorNoteOrigin.matches(pin, "mysql", ref.contentHash(), source.config(), options)).isTrue();
            assertThat(ConnectorNoteOrigin.matches(origin, "mysql", ref.contentHash(), source.config(), Map.of())).isTrue();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void oneFullRecoveryCannotReserveTheSameNewCaptureForDifferentDatabases(boolean same) {
        var key = new Srs("one", null, null, null, true);
        var first = new SourceResource("src", null, "mysql", Map.of("host", "source.invalid", "preImage", true),
                SourceMode.CDC, List.of(TableRef.literal("orders")), key, null);
        var second = new SourceResource("other", null, "mysql", same ? first.config()
                : Map.of("host", "other.invalid", "preImage", true), SourceMode.CDC, List.of(TableRef.literal("items")), key, null);
        var options = Map.<String,Object>of("preImage", true);
        var reader = new PipelineResource("flow", null, List.of(new SourceRef.Spec("src", true, options),
                new SourceRef.Spec("other", true, options)), null, null,
                new ServeBlock.Inline("serve", FromRef.regex("orders|items"),
                        List.of(new SyncElement("sync", "target", null, null, null, OnFullLoad.CLEAR)), null, null), null, null);
        store.artifacts().saveAll(List.of(first, second, reader));
        store.schemas().save(new DiscoveredSourceModel("other", "mysql", 1, new SourceModel(List.of(
                new SourceTable("items", List.of(new SourceField("id","BIGINT",TapstateType.INT64)), List.of("id"), List.of())))));
        stopped();
        String destination = PipelineSourceConfig.chain(reader, first);
        assertThat(PipelineSourceConfig.chain(reader, second)).isEqualTo(destination);
        if (same) {
            var plan = inspector.inspect(AUTH, SELECT);
            assertThat(plan.inputs().selectedTables()).containsEntry("src", Set.of("orders")).containsEntry("other", Set.of("items"));
            assertThat(inspector.inspectCurrent(AUTH, SELECT).manifest()).isEqualTo(plan.manifest());
        } else {
            for (var check : List.<org.assertj.core.api.ThrowableAssert.ThrowingCallable>of(
                    () -> inspector.inspect(AUTH, SELECT), () -> inspector.inspectCurrent(AUTH, SELECT),
                    () -> inspector.inspectContinuation(AUTH, SELECT))) {
                assertThatThrownBy(check).isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT);
                    assertThat(failure.args()).containsExactlyInAnyOrderEntriesOf(Map.of("source", "other", "pipelines", "flow",
                            "capture", io.tapstate.core.model.canonical.SourceCaptureIdentity.sharedCapture(destination)));
                });
            }
        }
        verify(configuration.capturePreparations(), never()).issueFirstCreate(any());
        verifyNoInteractionsExceptReads();
    }

    @Test void anUnusedSharedSourceDoesNotRequestASecondLogDuringRecovery() {
        var unused = new SourceResource("unused", null, "mysql", Map.of("host", "unused.invalid"), SourceMode.CDC,
                List.of(TableRef.literal("items")), null, null);
        store.artifacts().save(unused);
        store.schemas().save(new DiscoveredSourceModel("unused", "mysql", 1, new SourceModel(List.of(
                new SourceTable("items", List.of(new SourceField("id","BIGINT",TapstateType.INT64)), List.of("id"), List.of())))));
        store.artifacts().save(new io.tapstate.core.dsl.DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: flow
                source:
                  - { id: src, srs: true }
                  - { id: unused, srs: true, nodeConfig: { fail_cdc: true } }
                serve:
                  from: src.orders
                  sync:
                    - { source: target, on_full_load: clear }
                """));
        stopped();
        var result = inspector.inspect(AUTH, SELECT);
        assertThat(result.inputs().selectedTables()).containsEntry("unused", Set.of()).containsEntry("src", Set.of("orders"));
        verify(configuration.capturePreparations(), never()).inspectSharedOrigin(any(), eq("unused"), any(), any(), any());
    }

    @Test void interruptedRecoveryKeepsThePreparedPrivateOriginForAnInheritedSetting() {
        var options = Map.<String,Object>of("preImage", true);
        var source = new SourceResource("src", null, "mysql", options, SourceMode.CDC, List.of(TableRef.literal("orders")), null, null);
        store.artifacts().save(source);
        sharedReader(options);
        var initial = inspector.inspect(AUTH, SELECT);
        String namespace = "pdk.state.flow.capture.src";
        assertThat(initial.nodeConfigs().get(namespace)).isEqualTo(options);
        var node = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node"),
                new WorkloadOwner("node", "boot"), 1, 0, 1);
        when(preparations.read("flow")).thenReturn(Optional.of(new PipelinePreparation("flow", 2,
                PipelinePreparation.Phase.COMPLETE, SCOPE, UUID.randomUUID().toString(), node)));
        var plan = new StorageRecoveryCommands.Plan(UUID.randomUUID().toString(), null, AUTH, initial.manifest(),
                "b".repeat(64), 1, StorageRecoveryCommands.Phase.RUNNING);
        var commands = mock(StorageRecoveryCommands.class);
        when(configuration.recoveryCommands()).thenReturn(commands);
        when(commands.find(AUTH, plan.operationId())).thenReturn(Optional.of(plan));
        var permission = mock(CacheRecoveryStore.FullPreparation.class);
        var summary = recoveries.read("flow").orElseThrow();
        when(permission.recovery()).thenReturn(summary);
        when(recoveries.guardedBy(any())).thenReturn(recoveries);
        when(recoveries.authorizeFull(plan, "flow")).thenReturn(permission);
        when(intents.guardedBy(any())).thenReturn(intents);
        when(intents.startRecovered(permission, 2, initial.inputs().pipelineHash())).thenReturn(true);
        when(configuration.rebuilds()).thenReturn(mock(PipelineStateRebuilds.class));
        var notes = mock(RequiredNoteStore.class);
        when(configuration.requiredNotes()).thenReturn(notes);
        when(notes.guardedBy(any())).thenReturn(notes);
        when(notes.open(any())).thenAnswer(call -> new RequiredNoteScope(call.getArgument(0), 1));
        var token = new RequiredNoteScope(new RequiredNoteOwner(1, namespace, RequiredNoteOwner.Kind.PIPELINE, "flow", 2), 1);
        var saved = ConnectorNoteOrigin.capturePipeline("mysql", connectors.resolve("mysql"), source.config(), options);
        when(notes.originIfPresent(token)).thenReturn(Optional.of(saved));
        when(notes.prepareOrigin(any(), any())).thenAnswer(call -> call.getArgument(1));
        when(preparations.guardedBy(any())).thenReturn(preparations);
        var cache = mock(PipelineCachePreparations.class);
        var preparer = new PipelineFirstStatePreparer(new CacheBusinessScope("cluster", 1, "new-cache"), preparations,
                cache, () -> Optional.of(node), () -> {}, java.time.Clock.systemUTC(), java.time.Duration.ofSeconds(10));
        var recovery = new NativePipelineRecovery(configuration, new CachePreparation("auth", AUTH), store,
                preparer, connectors, mock(io.tapstate.runtime.engine.Engine.class),
                mock(PipelineCaptureCoordinator.class), mock(ExecutionAuthorization.class), () -> {}, () -> true,
                mock(PipelineStoreViews.class));
        org.springframework.test.util.ReflectionTestUtils.setField(recovery, "inspector", inspector);
        recovery.start(plan, true, 2);
        verify(cache).verifySources(SCOPE, initial.inputs());
        verify(notes).prepareOrigin(token, saved);
        var wrong = ConnectorNoteOrigin.capturePipeline("mysql", connectors.resolve("mysql"), options, Map.of("preImage", false));
        when(notes.originIfPresent(token)).thenReturn(Optional.of(wrong));
        assertThatThrownBy(() -> recovery.start(plan, true, 2)).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
        verify(intents).startRecovered(permission, 2, initial.inputs().pipelineHash());
    }

    @Test void aFiniteNestRequiresSharedAdmissionDuringFullRecovery() {
        var child = new Embed("items", Map.of("id", "id"), EmbedAs.ARRAY, "items", List.of("id"), null, null, true, List.of());
        var root = new NestRoot("orders", List.of("id"), null, false, List.of(child));
        var nest = Step.inline("assembled", FromClause.aliases(Map.of(
                "orders", FromRef.literal("src.orders"), "items", FromRef.literal("src.items"))),
                new TransformBody.Nest(null, null, null, null, root), null);
        var table = new SourceField("id", "BIGINT", TapstateType.INT64);
        store.schemas().save(new DiscoveredSourceModel("src", "mysql", 2, new SourceModel(List.of(
                new SourceTable("orders", List.of(table), List.of("id"), List.of()),
                new SourceTable("items", List.of(table), List.of("id"), List.of())))));
        store.artifacts().save(new SourceResource("src", null, "mysql", Map.of("host", "source.invalid"), SourceMode.CDC,
                List.of(TableRef.literal("orders"), TableRef.literal("items")), new Srs(null, null, null, null, true), null));
        var reader = new PipelineResource("flow", null, List.of(SourceRef.of("src", true, Map.of("nodeOnly", true))),
                List.of(nest), null, new ServeBlock.Inline("serve", FromRef.literal("assembled"),
                List.of(new SyncElement("sync", "target", null, null, null, OnFullLoad.CLEAR)), null, null),
                new Settings(null, null, null, null, ReadMode.SNAPSHOT_ONLY, null), null);
        store.artifacts().save(new PipelineResource(reader.id(), null, List.of(SourceRef.of("src", true, Map.of())),
                reader.transforms(), null, reader.serve(), reader.settings(), null));
        stopped();
        inspector.inspect(AUTH, SELECT);
        store.artifacts().save(reader);
        for (var check : List.<org.assertj.core.api.ThrowableAssert.ThrowingCallable>of(
                () -> inspector.inspect(AUTH, SELECT), () -> inspector.inspectCurrent(AUTH, SELECT),
                () -> inspector.inspectContinuation(AUTH, SELECT))) {
            assertThatThrownBy(check).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
        }
        verifyNoInteractionsExceptReads();
    }

    @Test void fullRecoveryCannotCreateANewIncompatibleSharedLog() {
        sharedReader(Map.of("nodeOnly", true));
        assertThatThrownBy(() -> inspector.inspect(AUTH, SELECT)).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
        var source = (SourceResource) store.artifacts().get("src").orElseThrow();
        var pipeline = (PipelineResource) store.artifacts().get("flow").orElseThrow();
        when(configuration.capturePreparations().inspectSharedOrigin(any(), anyString(), anyString(), anyString(), anyString()))
                .thenReturn(Optional.of(ConnectorNoteOrigin.capture("mysql", hashes.get("mysql"),
                        PipelineSourceConfig.settings(pipeline, source))));
        assertThatThrownBy(() -> inspector.inspect(AUTH, SELECT)).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
        verifyNoInteractionsExceptReads();
    }

    private void sharedReader(Map<String, Object> options) {
        var original = pipeline(OnFullLoad.CLEAR, null);
        store.artifacts().save(new PipelineResource(original.id(), original.metadata(),
                List.of(new SourceRef.Spec("src", true, options)), original.transforms(), original.view(),
                original.serve(), original.settings(), original.experimental()));
        stopped();
    }

    @Test void aPredecessorDoesNotOverrideTheTargetSourceArtifact() {
        sharedReader(Map.of());
        var previous = new PipelineIntentScope("cluster", 1, "old-cache", "flow", 1);
        var source = (SourceResource) store.artifacts().get("src").orElseThrow();
        var pipeline = (PipelineResource) store.artifacts().get("flow").orElseThrow();
        var base = PipelineSourceConfig.chain(pipeline, source);
        var chain = io.tapstate.core.model.canonical.SourceCaptureIdentity.versionedSharedChain(base, hashes.get("mysql"), null);
        var token = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(previous, chain), 1);
        var bound = new ConnectorRunBindings.Binding("src", PipelineNode.Purpose.CAPTURE, "mysql", "1.0",
                hashes.get("mysql"), token, io.tapstate.core.model.canonical.SourceCaptureIdentity.sharedCapture(chain), chain, base);
        when(intents.connectorBindings().previousForRecovery(SCOPE))
                .thenReturn(Optional.of(new ConnectorRunBindings(previous, 1, List.of(bound), null)));
        var notes = mock(RequiredNoteStore.class);
        when(configuration.requiredNotes()).thenReturn(notes);
        when(notes.guardedBy(any())).thenReturn(notes);
        when(notes.origin(token)).thenReturn(ConnectorNoteOrigin.capture("mysql", hashes.get("mysql"), source.config()));
        when(configuration.capturePreparations().inspectSharedOrigin(any(), anyString(), anyString(), anyString(), anyString()))
                .thenReturn(Optional.of(ConnectorNoteOrigin.capture("mysql", "d".repeat(64), source.config())));
        assertThatThrownBy(() -> inspector.inspect(AUTH, SELECT)).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.NOTE_ORIGIN_MISMATCH));
        verifyNoInteractionsExceptReads();
    }

    @Test void unsupportedRepeatedSettingIsAConflictWithOrWithoutSourceNotes() {
        var settings = Map.<String,Object>of("preImage", true);
        var source = new SourceResource("src", null, "mysql", settings, SourceMode.CDC, List.of(TableRef.literal("orders")), null, null);
        store.artifacts().save(source);
        sharedReader(settings);
        ConnectorProvisioner unsupported = id -> new ConnectorRef(List.of(), "fixture.Connector", "2.0.8", null, null, hashes.get(id), false);
        var planning = new PipelineRecoveryInspector(configuration, store, unsupported,
                (id, hash) -> new ConnectorCapabilities(functions.get(id)),
                (item, hash) -> store.schemas().get(item.id()).orElseThrow().model(), () -> {});
        var saved = ConnectorNoteOrigin.capturePipeline("mysql", unsupported.resolve("mysql"), settings, Map.of());
        for (var origin : List.of(Optional.<RequiredNoteOrigin>empty(), Optional.of(saved))) {
            when(configuration.capturePreparations().inspectSharedOrigin(any(), anyString(), anyString(), anyString(), anyString()))
                    .thenReturn(origin);
            assertThatThrownBy(() -> planning.inspect(AUTH, SELECT)).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
        }
        when(configuration.capturePreparations().inspectSharedOrigin(any(), anyString(), anyString(), anyString(), anyString()))
                .thenReturn(Optional.of(new RequiredNoteOrigin("mysql", "c".repeat(64), saved.settings())));
        assertThatThrownBy(() -> planning.inspect(AUTH, SELECT)).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.NOTE_ORIGIN_MISMATCH));
        verifyNoInteractionsExceptReads();
    }

    @Test void recoveryUsesLocalSettingsButBindsChecksToAuthoredArtifacts() {
        var original = pipeline(OnFullLoad.CLEAR, null);
        var pipeline = new PipelineResource(original.id(), original.metadata(),
                List.of(new SourceRef.Spec("src", true, Map.of("preImage", false))),
                original.transforms(), original.view(), original.serve(), original.settings(), original.experimental());
        store.artifacts().save(pipeline);
        var source = (SourceResource) store.artifacts().get("src").orElseThrow();
        var effective = PipelineSourceConfig.settings(pipeline, source);
        var previous = new PipelineIntentScope("cluster", 1, "old-cache", "flow", 1);
        var chain = PipelineSourceConfig.chain(pipeline, source);
        var token = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(previous, chain), 1);
        var bound = new ConnectorRunBindings.Binding("src", PipelineNode.Purpose.CAPTURE, "mysql", "1.0",
                hashes.get("mysql"), token, io.tapstate.core.model.canonical.SourceCaptureIdentity.sharedCapture(chain), chain);
        when(intents.connectorBindings().previousForRecovery(SCOPE))
                .thenReturn(Optional.of(new ConnectorRunBindings(previous, 1, List.of(bound), null)));
        var notes = mock(RequiredNoteStore.class);
        when(configuration.requiredNotes()).thenReturn(notes);
        when(notes.guardedBy(any())).thenReturn(notes);
        when(notes.origin(token)).thenReturn(ConnectorNoteOrigin.capture("mysql", hashes.get("mysql"), effective));
        stopped();
        var inherited = ConnectorNoteOrigin.capture("mysql", hashes.get("mysql"), effective);
        var legacy = PipelineSourceConfig.directCoordinate(pipeline.sourceReference("src"), source);
        var legacyToken = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(previous, legacy), 1);
        var prior = new ConnectorRunBindings.Binding("src", PipelineNode.Purpose.CAPTURE, "mysql", "1.0",
                hashes.get("mysql"), legacyToken, io.tapstate.core.model.canonical.SourceCaptureIdentity.sharedCapture(legacy), legacy, legacy);
        when(notes.origin(legacyToken)).thenReturn(inherited);
        when(intents.connectorBindings().previousForRecovery(SCOPE))
                .thenReturn(Optional.of(new ConnectorRunBindings(previous, 1, List.of(prior), null)));
        var artifacts = mock(LocalConnectorArtifacts.class);
        var captures = configuration.capturePreparations();
        when(captures.guardedBy(any())).thenReturn(captures);
        var start = new PipelineConnectorExecutions(intents, captures, notes, mock(SrsStoreViews.class), artifacts,
                scope -> true, java.time.Duration.ofSeconds(30));
        var ref = pipeline.sourceReference("src");
        var node = new PipelineConnectorExecutions.Node("src", PipelineNode.Purpose.CAPTURE, source.connector(), effective,
                chain, ref.nodeConfig(), legacy, PipelineSourceConfig.chain(SourceRef.bare(source.id()), source), source.id());
        var pin = new RequiredNoteScope(node.privateOwner(SCOPE), 1);
        var required = ConnectorNoteOrigin.capturePipeline("mysql", connectors.resolve("mysql"), effective, ref.nodeConfig());
        when(notes.open(pin.owner())).thenReturn(pin);
        when(notes.origin(pin)).thenReturn(required);
        when(artifacts.resolveRetained(notes, pin, required)).thenReturn(connectors.resolve("mysql"));
        assertThatThrownBy(() -> start.recoveryBinding(SCOPE, node, CanonicalHash.of(source), CanonicalHash.of(pipeline), () -> {}))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
        assertThatThrownBy(() -> inspector.inspectCurrent(AUTH, SELECT)).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
        when(intents.connectorBindings().previousForRecovery(SCOPE))
                .thenReturn(Optional.of(new ConnectorRunBindings(previous, 1, List.of(bound), null)));
        when(configuration.capturePreparations().inspectSharedOrigin(any(), anyString(), anyString(), anyString(), anyString()))
                .thenReturn(Optional.of(inherited));
        assertThat(start.recoveryBinding(SCOPE, node, CanonicalHash.of(source), CanonicalHash.of(pipeline), () -> {})).isNull();
        var result = inspector.inspect(AUTH, SELECT);
        assertThat(probedSources).singleElement().satisfies(probed -> {
            assertThat(probed.settings()).containsEntry("host", "source.invalid").doesNotContainKey("preImage");
            assertThat(probed.nodeConfig()).containsEntry("preImage", false);
        });
        assertThat(result.privateContexts().get("pdk.state.flow.capture.src").config()).isEqualTo(effective);
        assertThat(result.inputs().sourceHashes()).containsEntry("src", CanonicalHash.of(source));
        assertThat(result.inputs().pipelineHash()).isEqualTo(CanonicalHash.of(pipeline));
        assertThat(source.config()).doesNotContainKey("preImage");
        var originalHash = hashes.put("mysql", "d".repeat(64));
        assertThatThrownBy(() -> inspector.inspect(AUTH, SELECT)).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.NOTE_ORIGIN_MISMATCH));
        hashes.put("mysql", originalHash);
        var other = io.tapstate.core.model.canonical.SourceCaptureIdentity.pipelineShared(
                "mysql", effective, "former", ref.nodeConfig());
        var otherToken = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(previous, other), 1);
        var foreign = new ConnectorRunBindings.Binding("src", PipelineNode.Purpose.CAPTURE, "mysql", "1.0",
                hashes.get("mysql"), otherToken, io.tapstate.core.model.canonical.SourceCaptureIdentity.sharedCapture(other), other);
        when(notes.origin(otherToken)).thenReturn(inherited);
        when(intents.connectorBindings().previousForRecovery(SCOPE))
                .thenReturn(Optional.of(new ConnectorRunBindings(previous, 1, List.of(foreign), null)));
        assertThatThrownBy(() -> inspector.inspect(AUTH, SELECT)).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
        when(intents.connectorBindings().previousForRecovery(SCOPE)).thenReturn(Optional.empty());
        when(configuration.capturePreparations().inspectSharedOrigin(any(), eq("src"), eq(CanonicalHash.of(source)),
                eq("flow"), eq(CanonicalHash.of(pipeline))))
                .thenReturn(Optional.of(ConnectorNoteOrigin.capture("mysql", hashes.get("mysql"), source.config())));
        assertThatThrownBy(() -> inspector.inspect(AUTH, SELECT)).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.NOTE_ORIGIN_MISMATCH));
        verifyNoInteractionsExceptReads();
    }

    private void verifyNoInteractionsExceptReads() {
        verify(preparations,never()).issueFirstCreate(any(),any());verify(preparations,never()).complete(any());
        verify(intents,never()).compareAndSet(any(),anyLong(),any());
    }
}
