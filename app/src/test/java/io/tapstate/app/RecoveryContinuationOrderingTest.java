package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.pdk.ConnectorProvisioner;
import io.tapstate.control.core.*;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.*;
import io.tapstate.runtime.engine.Engine;
import io.tapstate.spi.store.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class RecoveryContinuationOrderingTest {
    private static StorageRoot root() {
        var mongo = new MongoProperties();
        mongo.setUri(null);
        return new StorageRoot(mongo, CloudRuntimeSettings.resolve(new CloudProperties()), null, BootId.fresh(),
                new MetricsHistoryProperties(), new RandomTokenSecrets(), java.time.Clock.systemUTC(), new byte[32]);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void coldStartupContinuesTheRecordedHistoryResetBeforeInstallingAuthentication(boolean resetFails) {
        var scope = new CacheAuthScope("cluster", 1, StorageBinding.Mode.OP, "original-cache", 1);
        var inventory = new ClusterHistoryResetInventory(Map.of("cache", List.of("cache_identity")),
                Set.of("cluster_recovery_queue"), "a".repeat(64));
        var manifest = new StorageRecoveryCommands.Manifest(
                new StorageRecoveryCommands.Selection(StorageRecoveryCommands.Extent.CLUSTER_HISTORY_RESET, Set.of()),
                Set.of(), Map.of(), "b".repeat(64), 0, null, inventory);
        var plan = new StorageRecoveryCommands.Plan(UUID.randomUUID().toString(), null, scope, manifest,
                "c".repeat(64), 1, StorageRecoveryCommands.Phase.RUNNING);
        var config = mock(MongoConfigurationDomain.class);
        when(config.pendingClusterHistoryReset()).thenReturn(Optional.of(plan));
        var runtime = mock(StorageRuntime.class);
        var original = mock(StorageRuntime.Bound.class);
        var replacement = mock(StorageRuntime.Bound.class);
        when(runtime.configuration()).thenReturn(Optional.of(config));
        when(runtime.requireConfiguration()).thenReturn(config);
        when(runtime.loadBound()).thenReturn(Optional.of(original));
        var refusal = StorageRuntime.unavailable();
        if (resetFails) when(runtime.continueClusterHistoryReset(plan)).thenThrow(refusal);
        else when(runtime.continueClusterHistoryReset(plan)).thenReturn(replacement);
        var authentication = mock(StorageAuthentication.class);
        var executor = new ManualExecutor();
        var root = root();
        ReflectionTestUtils.setField(root, "runtime", runtime);
        ReflectionTestUtils.setField(root, "authentication", authentication);
        ReflectionTestUtils.setField(root, "recoveryWorker", executor);

        root.loadExisting(ignored -> { throw new AssertionError("the separate stopped recovery owns business publication"); });

        assertThat(root.phase()).isEqualTo(StorageRoot.Phase.CACHE_UNAVAILABLE);
        verifyNoInteractions(authentication);
        executor.runQueued();
        verify(runtime, never()).startBusiness(any(), any());
        verify(runtime, never()).startInitialBusiness(any(), any());
        if (resetFails) {
            assertThat(root.phase()).isEqualTo(StorageRoot.Phase.CACHE_UNAVAILABLE);
            assertThat(root.recoveryFailure()).containsSame(refusal);
            verifyNoInteractions(authentication);
        } else {
            var order = inOrder(runtime, authentication);
            order.verify(runtime).continueClusterHistoryReset(plan);
            order.verify(authentication).invalidateFormal();
            order.verify(authentication).install(replacement);
            assertThat(root.phase()).isEqualTo(StorageRoot.Phase.AUTH_READY);
        }
    }

    @Test void aHistoryResetPreviewCannotConfirmAfterItsCacheInventoryChanges() {
        var scope = new CacheAuthScope("cluster", 1, StorageBinding.Mode.OP, "original-cache", 1);
        var original = new CachePreparation("auth", scope);
        var selection = new StorageRecoveryCommands.Selection(StorageRecoveryCommands.Extent.CLUSTER_HISTORY_RESET, Set.of());
        var inventory = new ClusterHistoryResetInventory(Map.of("cache", List.of("cache_identity")),
                Set.of("cluster_recovery_queue"), "a".repeat(64));
        var manifest = new StorageRecoveryCommands.Manifest(selection, Set.of(), Map.of(), "b".repeat(64), 0, null, inventory);
        var operation = UUID.randomUUID().toString();
        var planned = new StorageRecoveryCommands.Plan(operation, null, scope, manifest, "c".repeat(64), 1,
                StorageRecoveryCommands.Phase.PLANNED);
        var confirmed = new StorageRecoveryCommands.Plan(operation, null, scope, manifest, planned.planHash(), 1,
                StorageRecoveryCommands.Phase.CONFIRMED);
        var config = mock(MongoConfigurationDomain.class);
        var commands = mock(StorageRecoveryCommands.class);
        when(config.recoveryCommands()).thenReturn(commands);
        when(config.audit()).thenReturn(mock(AuditStore.class));
        when(commands.guardedBy(any())).thenReturn(commands);
        when(commands.plan(scope, manifest, null, null)).thenReturn(planned);
        when(commands.find(scope, operation)).thenReturn(Optional.of(planned));
        when(commands.confirm(planned)).thenReturn(confirmed);
        var runtime = mock(StorageRuntime.class);
        var bound = mock(StorageRuntime.Bound.class);
        var cache = mock(MongoCacheDomain.class);
        when(runtime.requireConfiguration()).thenReturn(config);
        when(runtime.current()).thenReturn(Optional.of(bound));
        when(runtime.boundForObservation()).thenReturn(Optional.of(bound));
        when(bound.preparation()).thenReturn(original);
        when(bound.cache()).thenReturn(cache);
        var observed = new AtomicReference<>(manifest);
        when(config.inspectClusterHistoryReset(eq(original), same(cache), eq(selection), any()))
                .thenAnswer(ignored -> observed.get());
        var executor = new ManualExecutor();
        var root = root();
        ReflectionTestUtils.setField(root, "runtime", runtime);
        ReflectionTestUtils.setField(root, "retainedAssembly", (Function<StorageRuntime.Bound, StorageRuntime.Business>) ignored -> null);
        ReflectionTestUtils.setField(root, "retainedTarget", (java.util.function.Supplier<StorageSetupService.DefaultTarget>) () -> null);
        ReflectionTestUtils.setField(root, "recoveryWorker", executor);
        var service = root.recoveryService(java.time.Clock.systemUTC());
        Runnable active = () -> {};
        assertThat(service.plan("admin", scope, active, selection, null, null)).isEqualTo(planned);
        when(config.configurationRevision()).thenReturn(planned.controlRevision());
        assertThat(service.presentation(planned).current()).isTrue();
        when(config.configurationRevision()).thenReturn(planned.controlRevision() + 1);
        assertThat(service.presentation(planned).current()).isFalse();
        assertThat(service.presentation(confirmed).current()).isFalse();

        var changedInventory = new ClusterHistoryResetInventory(inventory.namespaces(), inventory.missingResources(), "d".repeat(64));
        observed.set(new StorageRecoveryCommands.Manifest(selection, Set.of(), Map.of(), manifest.dependencyHash(),
                manifest.configurationRevision(), null, changedInventory));
        assertThatThrownBy(() -> service.confirm("admin", scope, active, operation, planned.planHash(), 1, true, true))
                .isInstanceOf(TapstateException.class);
        verify(commands, never()).confirm(any());
        assertThat(executor.queued).hasValue(null);

        observed.set(manifest);
        assertThat(service.confirm("admin", scope, active, operation, planned.planHash(), 1, true, true)).isEqualTo(confirmed);
        assertThat(executor.queued.get()).isNotNull();
    }


    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"CONFIRMED,false,false","RUNNING,false,false","CONFIRMED,true,false","RUNNING,true,false","CONFIRMED,false,true","RUNNING,false,true"})
    void aFreshSharedRecoveryStartsItsNativeOwnerBeforeQueuingTheOriginalOperation(StorageRecoveryCommands.Phase phase,boolean startupFails,boolean availabilityFails) {
        var auth=new CacheAuthScope("cluster",1,StorageBinding.Mode.OP,"cache",1);
        var previous=new CapturePreparation(new CacheBusinessScope("cluster",1,"cache"),CapturePreparation.Mode.SHARED_SRS,"mck-shared","capture-shared","mc-"+"a".repeat(64),UUID.randomUUID().toString());
        var snapshot=new SharedSrsRecoverySnapshot(previous,new WorkloadClaimFence(new WorkloadClaimKey("cluster",WorkloadClaimType.CAPTURE,"capture-shared"),new WorkloadOwner("node","boot"),1,0,1),"a".repeat(64),List.of(),Map.of());
        var manifest=new StorageRecoveryCommands.Manifest(new StorageRecoveryCommands.Selection(StorageRecoveryCommands.Extent.SHARED_SRS,Set.of(),"mck-shared","mck-shared"),Set.of(),Map.of(),"a".repeat(64),0,snapshot);
        var plan=new StorageRecoveryCommands.Plan(UUID.randomUUID().toString(),null,auth,manifest,"b".repeat(64),1,phase);
        var configuration=mock(MongoConfigurationDomain.class);var commands=mock(StorageRecoveryCommands.class);var setup=mock(StorageSetupStateStore.class);
        when(configuration.recoveryCommands()).thenReturn(commands);when(configuration.setupStates()).thenReturn(setup);
        when(setup.load()).thenReturn(new StorageSetupStateStore.Status(new StorageSetupScope("cluster","installation","setup",1),StorageSetupStateStore.Phase.COMPLETE,1));
        when(commands.current(auth)).thenReturn(Optional.of(plan));
        var runtime=mock(StorageRuntime.class);var bound=mock(StorageRuntime.Bound.class);var business=mock(NativeBusinessContext.class);var shared=mock(NativeSharedSrsRecovery.class);
        var originalBinding = new StorageBinding(setup.load().scope(), StorageBinding.Mode.OP, 1, "views",
                new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB, "mongodb://fixture/cache", "cache", null));
        when(bound.binding()).thenReturn(originalBinding);
        when(bound.cache()).thenReturn(mock(MongoCacheDomain.class));
        when(business.applicationDataVerification(any())).thenReturn(new DefaultSourceVerification.Verification(
                DefaultSourceVerification.Status.UNKNOWN, null, null));
        var current=new AtomicReference<StorageRuntime.Business>();
        when(runtime.configuration()).thenReturn(Optional.of(configuration));when(runtime.requireConfiguration()).thenReturn(configuration);
        when(runtime.loadBound()).thenReturn(Optional.of(bound));when(runtime.current()).thenReturn(Optional.of(bound));
        when(runtime.business()).thenAnswer(call -> Optional.ofNullable(current.get()));when(bound.preparation()).thenReturn(new CachePreparation("auth",auth));
        var ready=new java.util.concurrent.atomic.AtomicBoolean();
        doAnswer(call -> {if(availabilityFails)throw StorageRuntime.unavailable();ready.set(true);return null;}).when(business).awaitAvailability();
        when(business.sharedRecovery()).thenAnswer(call -> {if(!ready.get())throw StorageRuntime.unavailable();return shared;});
        Function<StorageRuntime.Bound,StorageRuntime.Business> assembly=ignored -> business;
        doAnswer(call -> {if(startupFails)throw StorageRuntime.unavailable();current.set(business);return null;}).when(runtime).startBusiness(bound,assembly);
        var executor=new ManualExecutor();var root=root();
        ReflectionTestUtils.setField(root,"runtime",runtime);
        ReflectionTestUtils.setField(root,"authentication",mock(StorageAuthentication.class));
        ReflectionTestUtils.setField(root,"recoveryWorker",executor);
        root.loadExisting(assembly,() -> mock(StorageSetupService.DefaultTarget.class));
        if(startupFails) {
            assertThat(root.phase()).isEqualTo(StorageRoot.Phase.AUTH_READY);assertThat(executor.queued.get()).isNull();
            verifyNoInteractions(business,shared);return;
        }
        assertThat(root.phase()).isEqualTo(StorageRoot.Phase.BUSINESS_READY);verify(runtime).startBusiness(bound,assembly);
        var bindings=mock(StorageBindingStore.class);when(configuration.bindings()).thenReturn(bindings);when(bindings.guardedBy(any())).thenReturn(bindings);
        when(bindings.cachePreparation()).thenReturn(Optional.of(new CachePreparation("auth",auth)));when(setup.guardedBy(any())).thenReturn(setup);
        when(commands.guardedBy(any())).thenReturn(commands);when(runtime.businessStarted()).thenReturn(true);
        when(configuration.storageStatusRead(anyBoolean())).thenAnswer(ignored ->
                new MongoConfigurationDomain.StorageStatusRead(new StorageSetupStateStore.View(setup.load(),
                        Optional.of(originalBinding), Optional.of(new CachePreparation("auth", auth))),
                        Optional.of(plan), 0, Optional.empty()));
        var caller=StorageControlAccess.ordinary(StorageBinding.Mode.OP,setup.load().scope(),auth,
                TapstatePrincipal.humanJwt(new VerifiedToken("admin",Scope.ADMIN)),null,() -> {});
        assertThat(root.snapshot(caller,() -> {}).allowedActions()).contains("storage.recovery.plan","storage.recovery.confirm","storage.recovery.status");
        verify(business,never()).sharedRecovery();assertThat(executor.queued.get()).isNotNull();executor.runQueued();
        if(availabilityFails) {
            assertThat(root.phase()).isEqualTo(StorageRoot.Phase.BUSINESS_READY);verify(business,never()).sharedRecovery();verifyNoInteractions(shared);
            assertThat(root.recoveryFailure().orElse(null)).isInstanceOf(io.tapstate.core.common.TapstateException.class);return;
        }
        verify(shared).run(plan);
        var order=inOrder(runtime,business);order.verify(runtime).startBusiness(bound,assembly);
        order.verify(business).awaitAvailability();order.verify(business).sharedRecovery();
    }

    @Test void aStopAfterContinuationWasQueuedCannotBeAdoptedAsItsNewStartRevision() {
        var auth=new CacheAuthScope("cluster",1,StorageBinding.Mode.OP,"new-cache",2);
        var scope=new PipelineIntentScope("cluster",1,"new-cache","p",2);
        var manifest=new StorageRecoveryCommands.Manifest(new StorageRecoveryCommands.Selection(StorageRecoveryCommands.Extent.PIPELINE,Set.of("p")),
                Set.of("p"),Map.of("p","c".repeat(64)),"a".repeat(64),0);
        var plan=new StorageRecoveryCommands.Plan(UUID.randomUUID().toString(),null,auth,manifest,"b".repeat(64),1,StorageRecoveryCommands.Phase.RUNNING);
        var configuration=mock(MongoConfigurationDomain.class);var commands=mock(StorageRecoveryCommands.class);var recoveries=mock(CacheRecoveryStore.class);
        var intents=mock(PipelineIntentStore.class);var notes=mock(RequiredNoteStore.class);var inspector=mock(PipelineRecoveryInspector.class);
        var preparer=mock(PipelineFirstStatePreparer.class);var inputs=mock(PipelinePreparationInputs.class);when(inputs.pipelineHash()).thenReturn("pipeline-hash");
        var permission=mock(CacheRecoveryStore.FullPreparation.class);
        when(permission.recovery()).thenReturn(new PipelineCacheRecovery(UUID.randomUUID().toString(),new PipelineIntentScope("cluster",1,"old-cache","p",1),scope));
        when(configuration.recoveryCommands()).thenReturn(commands);when(commands.find(auth,plan.operationId())).thenReturn(Optional.of(plan));
        when(configuration.cacheRecoveries()).thenReturn(recoveries);when(recoveries.guardedBy(any())).thenReturn(recoveries);when(recoveries.authorizeFull(plan,"p")).thenReturn(permission);
        var rebuilds=mock(PipelineStateRebuilds.class);when(configuration.rebuilds()).thenReturn(rebuilds);
        when(configuration.intents()).thenReturn(intents);when(intents.guardedBy(any())).thenReturn(intents);when(intents.startRecovered(any(),anyLong(),anyString())).thenReturn(true);
        when(configuration.requiredNotes()).thenReturn(notes);when(notes.guardedBy(any())).thenReturn(notes);
        var accepted=new PipelineIntentSnapshot(scope,2,new DesiredState("p",PipelineState.STOPPED,"pipeline-hash"));
        when(intents.load("p")).thenReturn(Optional.of(accepted));
        var recoveryScope=permission.recovery();when(recoveries.read("p")).thenReturn(Optional.of(recoveryScope));
        var executor=new ManualExecutor();var runtime=mock(StorageRuntime.class);var bound=mock(StorageRuntime.Bound.class);var business=mock(NativeBusinessContext.class);
        var recovery=new NativePipelineRecovery(configuration,new CachePreparation("operation",auth),mock(StorePort.class),preparer,mock(ConnectorProvisioner.class),mock(Engine.class),
                mock(PipelineCaptureCoordinator.class),mock(ExecutionAuthorization.class),() -> {},() -> true,mock(PipelineStoreViews.class));
        ReflectionTestUtils.setField(recovery,"inspector",inspector);
        var root=root();
        ReflectionTestUtils.setField(root,"runtime",runtime);
        ReflectionTestUtils.setField(root,"retainedAssembly",(Function<StorageRuntime.Bound,StorageRuntime.Business>)ignored -> business);
        ReflectionTestUtils.setField(root,"retainedTarget",(java.util.function.Supplier<StorageSetupService.DefaultTarget>)() -> mock(StorageSetupService.DefaultTarget.class));
        ReflectionTestUtils.setField(root,"recoveryWorker",executor);
        when(runtime.current()).thenReturn(Optional.of(bound));when(runtime.requireConfiguration()).thenReturn(configuration);when(runtime.business()).thenReturn(Optional.of(business));
        when(bound.preparation()).thenReturn(new CachePreparation("auth",auth));when(business.pipelineRecovery()).thenReturn(recovery);
        ReflectionTestUtils.invokeMethod(root,"scheduleRecovery",plan);
        when(intents.load("p")).thenReturn(Optional.of(new PipelineIntentSnapshot(scope,3,accepted.desired())));
        when(inspector.inspectContinuation(auth,manifest.selection())).thenReturn(new PipelineRecoveryInspector.Inspection(manifest,inputs,Map.of(),Map.of(),List.of(),3));
        executor.runQueued();
        verify(intents,never()).startRecovered(any(),anyLong(),anyString());
        verify(preparer,never()).prepareRecovered(any(),any(),any());
        assertThat(root.recoveryFailure().orElse(null)).isInstanceOf(io.tapstate.core.common.TapstateException.class);
    }
    @Test void completionPollProcessesTheRecoveryThatAppearsAfterAnIdleTick() {
        var auth = new CacheAuthScope("cluster", 1, StorageBinding.Mode.OP, "cache", 1);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "p", 2);
        var manifest = new StorageRecoveryCommands.Manifest(
                new StorageRecoveryCommands.Selection(StorageRecoveryCommands.Extent.PIPELINE, Set.of("p")),
                Set.of("p"), Map.of("p", "c".repeat(64)), "a".repeat(64), 0);
        var running = new StorageRecoveryCommands.Plan(UUID.randomUUID().toString(), null, auth, manifest,
                "b".repeat(64), 1, StorageRecoveryCommands.Phase.RUNNING);
        var configuration = mock(MongoConfigurationDomain.class);
        var commands = mock(StorageRecoveryCommands.class);
        var recoveries = mock(CacheRecoveryStore.class);
        var preparation = mock(CacheRecoveryStore.FullPreparation.class);
        var intents = mock(PipelineIntentStore.class);
        var views = mock(PipelineStoreViews.class);
        var state = mock(StateStore.class);
        when(configuration.recoveryCommands()).thenReturn(commands);
        var original = new CachePreparation("operation", auth);
        when(commands.currentForCompletion(original)).thenReturn(Optional.empty()).thenReturn(Optional.of(running));
        when(commands.guardedBy(any())).thenReturn(commands);
        when(configuration.cacheRecoveries()).thenReturn(recoveries);
        var recovery = new PipelineCacheRecovery(running.operationId(), null, scope);
        when(recoveries.read("p")).thenReturn(Optional.of(recovery));
        when(recoveries.authorizeFull(running, "p")).thenReturn(preparation);
        when(configuration.intents()).thenReturn(intents);
        when(intents.load("p")).thenReturn(Optional.of(new PipelineIntentSnapshot(scope, 1,
                new DesiredState("p", PipelineState.RUNNING, "hash"))));
        when(views.pipelineStates(scope)).thenReturn(state);
        when(state.read("p")).thenReturn(Optional.of(new CheckpointDoc("p", StateJson.of(PipelineState.COMPLETED),
                1, java.time.Instant.EPOCH)));
        var poller = new NativePipelineRecovery(configuration, original, mock(StorePort.class),
                mock(PipelineFirstStatePreparer.class), mock(ConnectorProvisioner.class), mock(Engine.class),
                mock(PipelineCaptureCoordinator.class), mock(ExecutionAuthorization.class), () -> {}, () -> true, views);

        poller.observeCompletion();
        verify(commands, never()).complete(any());
        verifyNoInteractions(recoveries);

        poller.observeCompletion();
        var order = inOrder(recoveries, preparation, state, commands);
        order.verify(recoveries).authorizeFull(running, "p");
        order.verify(preparation).requireActive();
        order.verify(state).read("p");
        order.verify(commands).complete(running);
    }

    private static final class ManualExecutor extends AbstractExecutorService {
        final AtomicReference<Runnable> queued=new AtomicReference<>();
        public void execute(Runnable task){if(!queued.compareAndSet(null,task))throw new AssertionError("already queued");}
        void runQueued(){Objects.requireNonNull(queued.getAndSet(null)).run();}
        public void shutdown(){}public List<Runnable> shutdownNow(){return List.of();}public boolean isShutdown(){return false;}
        public boolean isTerminated(){return false;}public boolean awaitTermination(long timeout,TimeUnit unit){return false;}
    }
}
