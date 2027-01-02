package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.pdk.ConnectorProvisioner;
import io.tapstate.adapters.pdk.PdkMysqlRetention;
import io.tapstate.runtime.engine.validation.ValidationLocalBudget;
import io.tapstate.control.core.*;
import io.tapstate.control.restapi.OperationRequestMappingHandlerMapping;
import io.tapstate.control.restapi.RuntimeHttpHandlers;
import io.tapstate.core.lifecycle.*;
import io.tapstate.core.model.*;
import io.tapstate.runtime.engine.Engine;
import io.tapstate.runtime.engine.nest.NestSettings;
import io.tapstate.runtime.scheduler.*;
import io.tapstate.runtime.srs.NativeSrsCaptureRunUnit;
import io.tapstate.runtime.srs.SnapshotBuffer;
import io.tapstate.runtime.srs.SourcePlacement;
import io.tapstate.spi.metrics.MetricsExport;
import io.tapstate.spi.store.*;
import jakarta.servlet.http.HttpServletRequest;
import java.time.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.beans.factory.support.BeanDefinitionRegistry;
import org.springframework.boot.DefaultApplicationArguments;
import org.springframework.context.*;
import org.springframework.context.annotation.*;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.core.annotation.AnnotationAwareOrderComparator;
import org.springframework.web.context.WebApplicationContext;
import org.springframework.web.context.support.GenericWebApplicationContext;
import org.springframework.web.method.HandlerTypePredicate;
import org.springframework.web.servlet.*;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;

/** One admitted runtime's workers, member providers and existing HTTP controllers share one immutable CACHE owner. */
final class NativeBusinessContext implements StorageRuntime.Business, RuntimeHttpHandlers {
    private final StorageRoot root;
    private final StorageRuntime.Bound original;
    private final ConfigurableApplicationContext parent;
    private final MongoConfigurationDomain configuration;
    private final AtomicBoolean active = new AtomicBoolean();
    private GenericApplicationContext context;
    private org.springframework.boot.availability.ApplicationAvailability availability;
    private ThreeLayerStorePort port;
    private NativeMemberStorage memberStorage;
    private RetiredPipelinePayloadCleanup payloadCleanup;
    private ManagedStorageInspection storageInspection;
    private NodeEngineAlertSource nodeEngineAlerts;
    private final java.util.concurrent.atomic.AtomicReference<CacheRttMonitor> cacheRttMonitor = new java.util.concurrent.atomic.AtomicReference<>();
    private final java.util.concurrent.atomic.AtomicReference<PipelineAlertRuntime> alertRuntime = new java.util.concurrent.atomic.AtomicReference<>();
    private final ShutdownAwait shutdown = new ShutdownAwait();
    private ShutdownOwners shutdownOwners;
    private final java.util.concurrent.atomic.AtomicReference<MemberStop> memberStop = new java.util.concurrent.atomic.AtomicReference<>();
    private List<HandlerMapping> handlers = List.of();
    private final AtomicBoolean initialTestSubmitted = new AtomicBoolean();
    private final java.util.concurrent.atomic.AtomicReference<Thread> initialTestCaller = new java.util.concurrent.atomic.AtomicReference<>();

    NativeBusinessContext(StorageRoot root, StorageRuntime.Bound original, ConfigurableApplicationContext parent) {
        this.root = root; this.original = original; this.parent = parent;
        this.configuration = root.runtime().requireConfiguration();
    }

    java.util.Optional<PipelineStateMappings.LogWindow> pipelineLogWindow(String id) {
        original.requireActive();
        return configuration.pipelineStates().logWindow(id);
    }

    @Override public synchronized void start() {
        original.requireBusiness();
        if (context != null) throw ThreeLayerStorePort.refused();
        if (parent instanceof WebApplicationContext web) {
            var child = new GenericWebApplicationContext(); child.setServletContext(web.getServletContext()); context = child;
        } else context = new GenericApplicationContext();
        context.setParent(parent); context.setEnvironment(parent.getEnvironment());
        var beans = context.getDefaultListableBeanFactory();
        beans.setConversionService(org.springframework.boot.convert.ApplicationConversionService.getSharedInstance());
        beans.registerSingleton("nativeBusinessContext", this);
        port = new ThreeLayerStorePort(configuration, original, this::prepareStartIntent,
                parent.getBeanProvider(CloudProductOutcomes.class).getIfAvailable() != null);
        port.joinPublicKey(parent.getEnvironment().getProperty("tapstate.join.target-public-key"));
        beans.registerSingleton("storePort", port);
        beans.registerSingleton("storageBindingStore", configuration.bindings());
        var diagnosticCandidate = parent.getBeanProvider(IsolatedConnectionDiagnostics.class).getIfAvailable();
        if (diagnosticCandidate != null && !diagnosticCandidate.matches(original.binding())) throw StorageRuntime.unavailable();
        var resultStore = original.cache().diagnosticResults(original.preparation().businessScope(), original::requireBusiness);
        beans.registerSingleton("activeConnectionDiagnostics", IsolatedConnectionDiagnostics.Active.INSTANCE);
        beans.registerSingleton("defaultSourceVerification", new DefaultSourceVerification(() -> {
            original.requireBusiness();
            var binding = configuration.bindings().load().orElseThrow(StorageRuntime::unavailable);
            if (!binding.equals(original.binding())) return Optional.empty();
            return configuration.artifacts().get(binding.defaultSourceId())
                    .filter(SourceResource.class::isInstance).map(SourceResource.class::cast);
        }, resultStore, parent.getBean(Clock.class), original.binding().defaultSourceId(), () -> {
            var fence = context.getBean(NodeSessionLease.class).currentFence().orElseThrow(StorageRuntime::unavailable);
            return new DefaultSourceVerification.Execution(fence.owner(), fence.claimGeneration());
        }, execution -> port.workloadClaims().read(new WorkloadClaimKey(original.preparation().businessScope().clusterId(),
                WorkloadClaimType.NODE_SESSION, execution.owner().nodeId()))
                .filter(reading -> reading.leased() && reading.claim().owner().equals(execution.owner())
                        && reading.claim().claimGeneration() == execution.generation()).isPresent(),
        result -> result.items().stream().anyMatch(item -> (io.tapstate.adapters.pdk.ConnectorError.TEST_TIMEOUT.code().equals(item.connectorErrorCode())
                || "connector.test-timeout".equals(item.connectorErrorCode()))),
        Duration.ofSeconds(60)));
        var overrides = new LinkedHashMap<String,Object>();
        overrides.put("connectionTestResultStore", resultStore);
        overrides.put("tokenStore", configuration.tokens());
        overrides.put("aiProviderSettingsStore", configuration.aiProviderSettings());
        overrides.put("retrySettingsStore", configuration.retrySettings());
        var providerClient = parent.getBeanProvider(AiProviderClient.class).getIfAvailable();
        if (providerClient != null) overrides.put("aiProviderClient", providerClient);
        overrides.put("auditStore", configuration.audit());
        overrides.put("clusterIdentityStore", configuration.clusterIdentity());
        overrides.put("clusterIdentityService", parent.getBean(ClusterIdentityService.class));
        overrides.put("credentialAuthenticator", parent.getBean(CredentialAuthenticator.class));
        for (String name : List.of("clock", "tokenSecrets", "signingSecret", "cloudRuntimeSettings", "bootId"))
            overrides.put(name, parent.getBean(name));
        context.addBeanFactoryPostProcessor(factory -> {
            var definitions = (BeanDefinitionRegistry)factory;
            for (String name : List.of("authStores", "userStore", "sessionStore", "cloudSessionStore", "loginService", "sessionService",
                    "bootstrapService", "accessTokenService", "tokenSigner", "viewStoreSeedRunner", "derivedSchemas"))
                if (definitions.containsBeanDefinition(name)) definitions.removeBeanDefinition(name);
            overrides.forEach((name, value) -> {
                if (definitions.containsBeanDefinition(name)) definitions.removeBeanDefinition(name);
                factory.registerSingleton(name, value);
            });
        });
        new AnnotatedBeanDefinitionReader(context).register(ControlPlaneConfiguration.class, HazelcastConfiguration.class, Wiring.class);
        try { context.refresh(); }
        catch (org.springframework.beans.BeansException failed) {
            for (Throwable cause = failed; cause != null; cause = cause.getCause())
                if (cause instanceof io.tapstate.core.common.TapstateException coded) throw coded;
            throw failed;
        }
        availability = context.getBean(EngineAvailability.class);
        memberStorage.admitted(context.getBean(NodeSessionLease.class));
        context.getBean(HazelcastInstance.class).getUserContext().put(JoinReplicaSink.STORE, (JoinReplicaSink.Admission) port::prepareJoinReplica);
        context.getBean(SeedSweepRunner.class).run(new DefaultApplicationArguments(new String[0]));
        var ordered = new ArrayList<>(context.getBeansOfType(HandlerMapping.class).values());
        AnnotationAwareOrderComparator.sort(ordered); handlers = List.copyOf(ordered);
        original.requireBusiness(); active.set(true);
        context.getBean(NativeValidationScheduler.class).start();
        nodeEngineAlerts = context.getBean(NodeEngineAlertSource.class);
        nodeEngineAlerts.start();
        startStorageInspection();
        startCacheRttMonitor();
    }

    private void startCacheRttMonitor() {
        var member = context.getBean(HazelcastInstance.class);
        var membership = context.getBean(ClusterMembershipGate.class);
        var node = context.getBean(NodeSessionLease.class);
        var alerts = alertRuntime.get();
        java.util.function.Supplier<WorkloadClaimFence> selected = () -> selectedStoragePublisher(member, membership, node);
        alerts.cacheRttOwner(() -> selected.get() != null);
        var auth = original.preparation().authScope();
        var binding = auth.cacheIncarnation() + ":" + auth.bindingVersion();
        alerts.srsGaps(new SrsGapAlerts(port::sharedLog, binding, () -> selected.get() != null, this::requireAlertHost,
                context.getBean(Clock.class)));
        if (!Boolean.TRUE.equals(parent.getEnvironment().getProperty("tapstate.storage.cache-rtt.enabled", Boolean.class, true))) return;
        var resource = new io.tapstate.core.alerting.AlarmKey.Resource("cluster-storage", "cache", binding);
        var probe = original.cache().latencyProbe();
        var monitor = new CacheRttMonitor(context.getBean(Clock.class), selected, probe::measure, probe::close,
                binding, context.getBean(MetricsExport.class), (sample, proof) -> alerts.cacheRttInput(resource, proof, sample));
        cacheRttMonitor.set(monitor);
        monitor.start();
    }

    private void startStorageInspection() {
        var member = context.getBean(HazelcastInstance.class);
        var membership = context.getBean(ClusterMembershipGate.class);
        var auth = original.preparation().authScope();
        var setup = original.binding().setup();
        var resource = new io.tapstate.core.alerting.AlarmKey.Resource("cluster", setup.clusterId(), setup.installationId());
        var cache = original.cache();
        storageInspection = new ManagedStorageInspection(context.getBean(Clock.class),
                () -> inspectionOwner(member, membership),
                List.of(new ManagedStorageInspection.Domain(io.tapstate.adapters.mongostore.SystemCollections.Database.CONFIG,
                                configuration::inspectStructure),
                        new ManagedStorageInspection.Domain(io.tapstate.adapters.mongostore.SystemCollections.Database.CACHE,
                                budget -> cache.inspectStructure(auth, budget))),
                observation -> alertRuntime.get().structureInspection(resource, this::requireAlertHost, observation.observedAt(),
                        observation.domain(), observation.differences(), observation.complete()));
        storageInspection.start(() -> cache.prepareSrsCapabilityStorage(original.preparation().businessScope(),
                original::requireBusiness));
    }

    private boolean inspectionOwner(HazelcastInstance member, ClusterMembershipGate membership) {
        return active.get() && selectedStoragePublisher(member, membership, context.getBean(NodeSessionLease.class)) != null;
    }

    private WorkloadClaimFence selectedStoragePublisher(HazelcastInstance member, ClusterMembershipGate membership, NodeSessionLease node) {
        try {
            if (!active.get() || !member.getLifecycleService().isRunning() || !membership.businessEligible()) return null;
            original.requireBusiness();
            var committed = membership.committed();
            if (committed == null) return null;
            var local = node.currentFence();
            var members = ClusterMembershipGate.dataMembersIfReadable(member);
            return members.stream().filter(committed.activeNodeIds()::contains).findFirst()
                    .flatMap(id -> local.filter(fence -> fence.owner().nodeId().equals(id))).orElse(null);
        } catch (io.tapstate.core.common.TapstateException inactive) {
            if (inactive.code() != ControlError.STORAGE_UNAVAILABLE) throw inactive;
            return null;
        } catch (RuntimeException changing) {
            if (!HazelcastLivePipelineRuns.theClusterIsChanging(changing)) throw changing;
            return null;
        }
    }

    @Override public void afterInitialReady() {
        if (!initialTestSubmitted.compareAndSet(false, true)) return;
        var caller = new Thread(() -> {
            try {
                original.requireBusiness();
                var binding = configuration.bindings().load().filter(original.binding()::equals).orElseThrow(StorageRuntime::unavailable);
                var source = configuration.artifacts().get(binding.defaultSourceId()).filter(SourceResource.class::isInstance)
                        .map(SourceResource.class::cast).orElseThrow(StorageRuntime::unavailable);
                context.getBean(ConnectionTestService.class).test(source.id(), source.connector(), source.config(),
                        "installation:" + binding.setup().installationId());
            } catch (io.tapstate.core.common.TapstateException failed) {
                org.slf4j.LoggerFactory.getLogger(NativeBusinessContext.class).warn("Default Source test unavailable [{}]", failed.code().code());
            } catch (RuntimeException | Error defect) {
                org.slf4j.LoggerFactory.getLogger(NativeBusinessContext.class).error("Default Source test defect [{}]", defect.getClass().getName());
                throw defect;
            }
        }, "tapstate-initial-default-source-test");
        caller.setDaemon(true); initialTestCaller.set(caller); caller.start();
    }
    boolean canTestDefaultSource(DefaultSourceVerification.Verification verification) {
        if (!active.get()) return false;
        var tester = context.getBean(ConnectionTester.class);
        return (!(tester instanceof io.tapstate.adapters.pdk.PdkConnectionTester pdk) || pdk.defaultTestAvailable())
                && verification.status() != DefaultSourceVerification.Status.CHECKING;
    }

    Optional<org.springframework.boot.availability.ApplicationAvailability> availability() {
        return active.get() ? Optional.ofNullable(availability) : Optional.empty();
    }

    Object hostedMcpCall(io.tapstate.hostedmcp.HostedMcpCredentialVerifier.VerifiedRequest request,
            io.tapstate.control.core.Operation operation, java.util.Map<String, Object> arguments,
            java.time.Clock clock) {
        if (!available()) throw StorageRuntime.unavailable();
        original.requireBusiness();
        return new io.tapstate.hostedmcp.HostedMcpOperations(
                context.getBean(io.tapstate.control.core.SourceProjectionService.class),
                context.getBean(io.tapstate.control.core.PipelineViewService.class),
                context.getBean(io.tapstate.control.core.PipelineDraftService.class),
                context.getBean(io.tapstate.control.core.AuditGate.class),
                clock)
                .execute(request, operation, arguments);
    }
    /** CONFIG-backed monitoring remains available while an expired data-member lease fences business IO. */
    private void requireAlertHost() {if(!active.get())throw StorageRuntime.unavailable();original.requireBusiness();}
    Optional<PipelineAlertRuntime.Health> alertHealth() {
        Object runtime=context==null?null:context.getBeanFactory().getSingleton("pipelineAlertRuntime");
        return runtime instanceof PipelineAlertRuntime alerts?Optional.of(alerts.health()):Optional.empty();
    }

    /** A local preparation hint never grants storage or Jet submission authority. */
    static boolean localCapturePreparationLease(boolean cloud, ClusterProperties.Profile profile,
            HazelcastProperties.DiscoveryMode discovery, StorageBinding.Mode mode, HazelcastInstance member,
            ClusterMembershipGate membership, PipelineActuationOwnership ownership, ExecutionFence original) {
        if (cloud || profile != ClusterProperties.Profile.SINGLE || discovery != HazelcastProperties.DiscoveryMode.NONE
                || mode != StorageBinding.Mode.OP || original == null || original.scope() == null || original.executionGeneration() < 1) return false;
        var expected = new WorkloadClaimFence(new WorkloadClaimKey(original.scope().clusterId(), WorkloadClaimType.PIPELINE_ACTUATION, original.pipelineId()),
                new WorkloadOwner(original.ownerNodeId(), original.ownerBootId()), original.claimGeneration(), original.executionGeneration(), original.topologyRevision());
        return NativeStoppedTerminalRecheck.localEvidence(member, membership, expected)
                && original.ownerBootId().equals(member.getCluster().getLocalMember().getAttribute(ClusterMembershipGate.BOOT_ID_ATTRIBUTE))
                && ownership.hasLocalWriterLease(original);
    }

    private void prepareStartIntent(PipelineIntentScope scope, long intentRevision, PipelinePreparationInputs captured) {
        original.requireBusiness();
        var preparer = context.getBean(PipelineFirstStatePreparer.class);
        if (captured != null) {
            preparer.prepareForStartIntent(scope, captured, intentRevision);
            return;
        }
        var capturedPreparation = capturePreparation(scope);
        preparer.prepareForStartIntent(scope, capturedPreparation.inputs(), intentRevision);
        preparer.verifyRetainedSources(scope, capturedPreparation.inputs(),
                io.tapstate.core.model.ReadMode.effective(capturedPreparation.expanded()));
    }

    private record CapturedPreparation(ArtifactStore snapshot, PipelineResource expanded,
            SourceModelSnapshot models, PipelinePreparationInputs inputs) {}

    private CapturedPreparation capturePreparation(PipelineIntentScope scope) {
        return capturePreparation(scope, null);
    }

    private CapturedPreparation capturePreparation(PipelineIntentScope scope, SinkPreparationStore.StoppedBatch stopped) {
        var snapshot = ReadOnlyArtifactSnapshot.capture(context.getBean(ArtifactStore.class));
        var saved = StoredArtifacts.requirePipeline(snapshot, scope.pipelineId());
        var authored = stopped == null ? saved : StoreBackedDagSource.retainedMatchDefinition(saved, stopped);
        if (authored != saved) snapshot = ReadOnlyArtifactSnapshot.overlay(snapshot, List.of(authored));
        var expanded = PipelineInlining.inline(authored, snapshot);
        var sources = new LinkedHashMap<String,SourceResource>();
        for (var id : expanded.sourceIds()) sources.put(id, StoredArtifacts.requireSource(snapshot, id));
        var models = SourceModelSnapshot.capture(scope.pipelineId(), sources.values(), port.schemas());
        var inputs = models.preparationInputs(scope, authored, expanded, sources);
        if (stopped != null && !inputs.equals(stopped.authoring())) throw ThreeLayerStorePort.refused();
        return new CapturedPreparation(snapshot, expanded, models, inputs);
    }

    Map<OperatorPlacement, Long> inspectStoppedNest(PipelineIntentSnapshot intent, long epoch,
            java.util.function.BiConsumer<String, io.tapstate.runtime.engine.nest.NestOutputReplay> visitor) {
        return inspectStoppedNest(intent, epoch, null, (dag, plan, captured, scan, guard) ->
                plan.inspect(scan, (key, stored) -> visitor.accept(key, stored.replay())), null);
    }

    /** Read-only pairing check. A successful comparison cannot authorize a source handoff. */
    String verifyStoppedNestRows(PipelineIntentSnapshot intent, long epoch, PipelineResource candidate) {
        return prepareStoppedNestRows(intent, epoch, candidate, null);
    }

    /**
     * Deliver only after pairing, source coverage and the stopped boundary have all passed. The receiver
     * must discard its private copy on failure. Delivery grants no authority to activate a writer.
     */
    String prepareStoppedNestRows(PipelineIntentSnapshot intent, long epoch, PipelineResource candidate,
            java.util.function.BiConsumer<String, byte[]> receiver) {
        var version = io.tapstate.core.model.canonical.CanonicalHash.of(candidate);
        Runnable requireVersion = () -> {
            if (!version.equals(io.tapstate.core.model.canonical.CanonicalHash.of(candidate))) {
                throw ThreeLayerStorePort.refused();
            }
        };
        try (var stage = receiver == null ? null : StoppedNestStaging.open()) {
            var checks = new StoppedChecks(candidate);
            inspectStoppedNest(intent, epoch, checks, (dag, plan, captured, scan, guard) -> {
                var tables = dag.stoppedNestCandidate(plan, captured.models(), candidate);
                for (var table : tables.tables().values()) checks.candidate.add(table.preparation());
                return StoppedSyncTargets.verify(plan, captured.expanded(), captured.snapshot(),
                        checks.connectors, context.getBean(ValidationMemberResources.Member.class),
                        tables, scan, guard, checks.targets, stage == null ? null : stage::append);
            }, stage == null ? null : guard -> {
                requireVersion.run();
                stage.deliver(guard, receiver);
            });
            requireVersion.run();
            return version;
        }
    }

    private interface StoppedInspection {
        Map<OperatorPlacement, Long> inspect(StoreBackedDagSource dag, StoppedNestOutputs plan, CapturedPreparation captured,
                NativeStoppedTerminalRecheck.Scan scan, Runnable guard);
    }

    private Map<OperatorPlacement, Long> inspectStoppedNest(PipelineIntentSnapshot intent, long epoch,
            StoppedChecks checks, StoppedInspection inspection, java.util.function.Consumer<Runnable> afterChecks) {
        return inspectStoppedSync(intent, epoch, checks, (dag, captured, targets, coverage, scan, guard) -> {
            var plan = dag.stoppedNestOutputs(intent.scope(), captured.expanded(), captured.models(),
                    targets, port.operatorStateStores().defaultDatabase(), coverage);
            return inspection.inspect(dag, plan, captured, scan, guard);
        }, afterChecks);
    }

    /** The roster is a planning result. A source snapshot and target pairing are still required. */
    List<SinkPreparationStore.Input> stoppedSyncPreparations(PipelineIntentSnapshot intent, long epoch,
            PipelineResource candidate) {
        return inspectOrdinary(intent, epoch, candidate, null, (plan, captured, guard) -> plan.preparations());
    }

    Map<String, Long> compareStoppedSyncRows(PipelineIntentSnapshot intent, long epoch, PipelineResource candidate) {
        var checks = new StoppedChecks(candidate);
        return inspectOrdinary(intent, epoch, candidate, checks,
                (plan, captured, guard) -> compareOrdinary(plan, captured, checks, guard));
    }

    private Map<String, Long> compareOrdinary(StoreBackedDagSource.StoppedSyncPlan plan,
            CapturedPreparation captured, StoppedChecks checks, Runnable guard) {
        checks.candidate.addAll(plan.preparations());
        var counts = new java.util.LinkedHashMap<String, Long>();
        var connectors = checks.connectors;
        var resources = context.getBean(ValidationMemberResources.Member.class);
        for (var stream : plan.streams()) {
            long count = StoppedSyncTargets.compare(captured.expanded(), captured.snapshot(), connectors,
                    resources, stream.destinations(), guard, checks.targets, accept -> stream.read(connectors, resources, guard, accept));
            counts.put(stream.stream(), count);
        }
        return Map.copyOf(counts);
    }

    private NativeStoppedTerminalRecheck terminalRecheck() {
        return new NativeStoppedTerminalRecheck(configuration, original.cache(), context.getBean(Engine.class),
                context.getBean(HazelcastExecutionPlans.class),
                new HazelcastOperatorReadiness(context.getBean(HazelcastInstance.class), Duration.ofSeconds(30)),
                memberStorage::requireNode);
    }

    private java.util.function.BiConsumer<String, String> stoppedSourceCheck(CapturedPreparation captured,
            StoppedChecks checks, Runnable guard, SinkPreparationStore.Key key) {
        return (binding, token) -> {
            if (checks == null) return;
            guard.run();
            var reference = captured.expanded().sourceReference(binding);
            var source = PipelineSourceConfig.effective(reference, StoredArtifacts.requireSource(captured.snapshot(), reference.id()));
            var connector = checks.connectors.source(binding);
            var budget = new ValidationLocalBudget.Amount(NativeValidationPdkRows.rowReadBytes(connector), 0, 1, 1);
            try (var reservation = context.getBean(ValidationMemberResources.Member.class).reserve(budget, 0)) {
                if (!PdkMysqlRetention.retained(NativeValidationPdkRows.rowConnection(source, connector), connector, token)) {
                    throw StoreBackedDagSource.unverifiedSelection(key.scope().pipelineId(), key.nodeId(), key.target());
                }
            }
            guard.run();
        };
    }

    private List<SinkPreparationStore.Input> prepareRetainedSwitch(PipelineConvergencePass pass,
            ReadOnlyArtifactSnapshot snapshot, SourceModelSnapshot models, PipelinePreparationInputs inputs,
            List<SinkPreparationStore.Input> targets, SinkPreparationStore.Key changed) {
        var scope = pass.scope();
        var id = scope.pipelineId();
        var prior = pass.claim();
        var applied = pass.metricState().stoppedStart().orElseThrow(ThreeLayerStorePort::refused);
        var cache = original.cache();
        var terminal = terminalRecheck();
        Runnable guard = () -> {
            pass.requirePipeline(id);
            memberStorage.requireNode();
            if (Thread.currentThread().isInterrupted()) throw ThreeLayerStorePort.refused();
        };
        Runnable requireBoundary = () -> {
            guard.run();
            configuration.keyMoveWindows().requireClear(id);
            if (configuration.intents().loadForActuation(id).filter(pass.intent()::equals).isEmpty()
                    || cache.pipelineStates(scope).read(id).filter(applied::equals).isEmpty()
                    || !terminal.terminal(scope, prior, prior.equals(pass.claim()) ? null : pass.claim())
                    || !snapshot.sameInventory(ReadOnlyArtifactSnapshot.captureForStart(context.getBean(ArtifactStore.class), id))) {
                throw ThreeLayerStorePort.refused();
            }
        };
        requireBoundary.run();
        var baseline = cache.stoppedTargetBatch(scope, prior, null, guard, null, List.of());
        if (!baseline.receipts().stream().map(SinkPreparationStore.Snapshot::input).toList().equals(targets)) {
            throw ThreeLayerStorePort.refused();
        }
        requireMatchSwitchAuthoring(id, changed, baseline, inputs);
        var candidate = StoredArtifacts.requirePipeline(snapshot, id);
        var previous = StoreBackedDagSource.retainedMatchDefinitionOrNull(candidate, baseline);
        if (previous == null) {
            throw StoreBackedDagSource.unverifiedSelection(id, changed.nodeId(), changed.target());
        }
        var definitions = ReadOnlyArtifactSnapshot.overlay(snapshot, List.of(previous));
        var expanded = PipelineInlining.inline(previous, definitions);
        if (!(expanded.serve() instanceof ServeBlock.Inline serve) || serve.sync() == null) throw ThreeLayerStorePort.refused();
        var captured = new CapturedPreparation(definitions, expanded, models, baseline.authoring());
        var coverage = StoppedWriterCoverage.retainedSwitch(cache, scope, prior, captured.inputs(), serve, guard);
        var dag = new StoreBackedDagSource(port, context.getBean(NestSettings.class), definitions);
        var checks = new StoppedChecks(candidate);
        var executions = context.getBean(PipelineConnectorExecutions.class);
        var nodes = dag.connectorNodes(expanded, models);
        var chains = new LinkedHashMap<String, String>();
        coverage.shared().forEach((binding, progress) -> chains.put(binding, progress.context().key().miningChainId()));
        checks.connectors = executions.stopped(new ExecutionFence(scope, prior), nodes, chains, guard);
        java.util.function.Supplier<PipelineConvergencePass.PreparedNest> prepareNest = null;
        if (StoreBackedDagSource.startsWithNest(expanded)) {
            var plan = dag.stoppedNestOutputs(scope, expanded, models, targets,
                    port.operatorStateStores().defaultDatabase(), coverage);
            var tables = dag.stoppedNestCandidate(plan, models, candidate);
            for (var table : tables.tables().values()) checks.candidate.add(table.preparation());
            prepareNest = () -> {
                requireBoundary.run();
                return prepareOpeningNest(pass, applied.epoch(), plan, tables, captured, checks, guard);
            };
        } else {
            var plan = dag.stoppedSyncPlan(scope, models, targets, candidate);
            compareOrdinary(plan, captured, checks, guard);
        }
        var change = verifiedMatchFieldChange(id, changed, baseline, inputs, checks.candidate, checks.layout);
        var business = new CacheBusinessScope(scope.clusterId(), scope.bindingVersion(), scope.cacheIncarnation());
        var logs = coverage.shared().isEmpty() ? null : KeyMoveRecovery.requireStoppedLogs(cache.srs(business, guard),
                coverage.shared().values(), guard, stoppedSourceCheck(captured, checks, guard, targets.getFirst().key()));
        checks.connectors.requireCurrent().run();
        if (!baseline.equals(cache.stoppedTargetBatch(scope, prior, captured.inputs(), guard, change.targets(), checks.layout))) {
            throw ThreeLayerStorePort.refused();
        }
        pass.guardOriginal(prior).run();
        Runnable requireCurrent = () -> {
            requireBoundary.run();
            checks.connectors.requireCurrent().run();
            var selected = executions.selection(scope, guard);
            for (var node : nodes) {
                if (!checks.connectors.matches(selected, node, chains.get(node.id()))) {
                    throw ThreeLayerStorePort.refused();
                }
            }
        };
        pass.stageRetainedSwitch(new PipelineConvergencePass.RetainedSwitch(prior, change, coverage,
                requireCurrent, () -> {
                    checks.targets.forEach(Runnable::run);
                    return logs == null ? Map.of() : logs.verify();
                }, prepareNest));
        return change.targets();
    }

    static void requireMatchSwitchAuthoring(String pipelineId, SinkPreparationStore.Key changed,
            SinkPreparationStore.StoppedBatch baseline, PipelinePreparationInputs candidate) {
        var original = baseline.authoring();
        if (baseline.receipts().isEmpty()
                || original.pipelineHash().equals(candidate.pipelineHash())
                || !original.sourceHashes().equals(candidate.sourceHashes())
                || !original.selectedTables().equals(candidate.selectedTables())
                || !original.directChannels().equals(candidate.directChannels())) {
            throw StoreBackedDagSource.unverifiedSelection(pipelineId, changed.nodeId(), changed.target());
        }
    }

    static SinkPreparationStore.MatchFieldChange verifiedMatchFieldChange(String pipelineId,
            SinkPreparationStore.Key changed, SinkPreparationStore.StoppedBatch baseline,
            PipelinePreparationInputs candidate, List<SinkPreparationStore.Input> targets,
            List<SinkPreparationStore.MatchLayout> layout) {
        requireMatchSwitchAuthoring(pipelineId, changed, baseline, candidate);
        if (targets.size() != baseline.receipts().size()) {
            throw StoreBackedDagSource.unverifiedSelection(pipelineId, changed.nodeId(), changed.target());
        }
        return new SinkPreparationStore.MatchFieldChange(baseline, candidate, targets, layout);
    }

    private PipelineConvergencePass.PreparedNest prepareOpeningNest(PipelineConvergencePass pass, long epoch,
            StoppedNestOutputs plan, StoreBackedDagSource.StoppedNestCandidate tables,
            CapturedPreparation captured, StoppedChecks checks, Runnable guard) {
        var stage = StoppedNestStaging.open();
        try {
            var proof = new java.util.concurrent.atomic.AtomicReference<SinkPreparationStore.NestReplacement>();
            NativeStoppedTerminalRecheck.Scan scan = visitor -> {
                var reading = original.cache().readStartingNest(pass.scope(), pass.claim(), epoch, guard,
                        (placement, key, state, pending) -> {
                            if (pending) throw PipelineKeyMoveWindows.unresolved(pass.scope().pipelineId());
                            visitor.accept(placement, key, state, false);
                        }, plan.root(), receiver -> stage.replay(guard, receiver));
                if (!proof.compareAndSet(null, reading.replacement())) throw ThreeLayerStorePort.refused();
                checks.targets.add(reading.reading().requireCurrent());
                return reading.reading().counts();
            };
            // Changing a Nest writer's match fields does not reconcile external edits.
            // Keep index admission and the atomic replacement of the last visible keys.
            StoppedSyncTargets.requireNestIndexes(captured.expanded(), captured.snapshot(), checks.connectors,
                    context.getBean(ValidationMemberResources.Member.class), tables, guard, checks.targets);
            plan.candidates(scan, (key, stored) -> stage.append(key, tables.inferred()
                    ? stored.prepareInferred(tables.outputs()) : stored.prepare(tables.outputs())));
            stage.seal();
            return new PipelineConvergencePass.PreparedNest(stage, Objects.requireNonNull(proof.get()));
        } catch (RuntimeException | Error failure) {
            stage.close();
            throw failure;
        }
    }

    private interface OrdinaryInspection<T> {
        T inspect(StoreBackedDagSource.StoppedSyncPlan plan, CapturedPreparation captured, Runnable guard);
    }

    private <T> T inspectOrdinary(PipelineIntentSnapshot intent, long epoch, PipelineResource candidate,
            StoppedChecks checks, OrdinaryInspection<T> inspection) {
        var version = io.tapstate.core.model.canonical.CanonicalHash.of(candidate);
        var result = inspectStoppedSync(intent, epoch, checks, (dag, captured, targets, coverage, scan, guard) ->
                inspection.inspect(dag.stoppedSyncPlan(intent.scope(), captured.models(), targets, candidate), captured, guard), null);
        if (!version.equals(io.tapstate.core.model.canonical.CanonicalHash.of(candidate))) throw ThreeLayerStorePort.refused();
        return result;
    }

    private static final class StoppedChecks {
        final List<SinkPreparationStore.MatchLayout> layout;
        StoppedChecks(PipelineResource candidate) {
            layout = SinkPreparationStore.MatchLayout.of(candidate.serve());
        }
        PipelineConnectorExecutions.StoppedArtifacts connectors;
        final List<SinkPreparationStore.Input> candidate = new java.util.ArrayList<>();
        final List<Runnable> targets = new java.util.ArrayList<>();
    }

    private interface SyncInspection<T> {
        T inspect(StoreBackedDagSource dag, CapturedPreparation captured, List<SinkPreparationStore.Input> targets,
                StoppedWriterCoverage coverage, NativeStoppedTerminalRecheck.Scan scan, Runnable guard);
    }

    private <T> T inspectStoppedSync(PipelineIntentSnapshot intent, long epoch, StoppedChecks checks, SyncInspection<T> inspection,
            java.util.function.Consumer<Runnable> afterChecks) {
        if (!available()) throw StorageRuntime.unavailable();
        var recheck = terminalRecheck();
        return recheck.inspectStopped(context.getBean(PipelineActuationOwnership.class), intent, epoch, (claim, guard, scan, requireStopped) -> {
            var scope = intent.scope();
            var cache = original.cache();
            var baseline = cache.stoppedTargetBatch(scope, claim, null, guard, null, List.of());
            var captured = capturePreparation(scope, baseline);
            var targets = baseline.receipts();
            if (!(captured.expanded().serve() instanceof ServeBlock.Inline serve) || serve.sync() == null) {
                throw ThreeLayerStorePort.refused();
            }
            var coverage = StoppedWriterCoverage.capture(cache, scope, claim, captured.inputs(), serve, guard);
            var dag = new StoreBackedDagSource(port, context.getBean(NestSettings.class), captured.snapshot());
            if (checks != null) {
                var chains = new LinkedHashMap<String, String>();
                coverage.shared().forEach((binding, progress) -> chains.put(binding, progress.context().key().miningChainId()));
                checks.connectors = context.getBean(PipelineConnectorExecutions.class).stopped(new ExecutionFence(scope, claim),
                        dag.connectorNodes(captured.expanded(), captured.models()), chains, guard);
            }
            var result = inspection.inspect(dag, captured, targets.stream().map(SinkPreparationStore.Snapshot::input).toList(),
                    coverage, scan, guard);
            var checkSource = stoppedSourceCheck(captured, checks, guard, targets.getFirst().input().key());
            // Without a delivery step, complete the comparison before the sole source and receipt check.
            if (afterChecks == null && checks != null) checks.targets.forEach(Runnable::run);
            Runnable checkDirect = () -> coverage.direct().forEach((binding, state) -> checkSource.accept(binding, state.resumeToken()));
            checkDirect.run();
            Runnable requireRetained = null;
            if (!coverage.shared().isEmpty()) {
                var business = new CacheBusinessScope(scope.clusterId(), scope.bindingVersion(), scope.cacheIncarnation());
                requireRetained = KeyMoveRecovery.requireStoppedLogs(cache.srs(business, guard), coverage.shared().values(), guard, checkSource);
            }
            Runnable requireReceipts = () -> {
                if (checks != null) checks.connectors.requireCurrent().run();
                if (!coverage.equals(StoppedWriterCoverage.capture(cache, scope, claim, captured.inputs(), serve, guard))
                        || !baseline.equals(cache.stoppedTargetBatch(scope, claim, captured.inputs(), guard,
                                checks == null ? null : checks.candidate, checks == null ? List.of() : checks.layout))) {
                    throw ThreeLayerStorePort.refused();
                }
            };
            requireReceipts.run();
            if (afterChecks != null) {
                requireStopped.run();
                afterChecks.accept(guard);
                // Root delivery can outlive the first target scan.
                // This detects changed mappings, but cannot exclude writers after the final read.
                checks.targets.forEach(Runnable::run);
                checkDirect.run();
                if (requireRetained != null) requireRetained.run();
                requireReceipts.run();
            }
            return result;
        });
    }

    private StoreBackedDerivedSchemas.Command modelCommand(String pipeline, PipelineActuationOwnership ownership) {
        return modelCommand(pipeline, ownership, false);
    }

    private StoreBackedDerivedSchemas.Command modelCommand(String pipeline, PipelineActuationOwnership ownership,
            boolean publication) {
        return modelCommand(pipeline, ownership, publication, null);
    }

    private StoreBackedDerivedSchemas.Command modelCommand(String pipeline, PipelineActuationOwnership ownership,
            boolean publication, Duration localPassWait) {
        if (publication) {
            memberStorage.requireNode();
            var captured = port.draftAuthoringScope(pipeline);
            if (captured.isPresent()) {
                var scope = captured.orElseThrow();
                var models = configuration.publicationAuthoringModels(scope);
                var node = context.getBean(NodeSessionLease.class).currentFence().orElseThrow(ThreeLayerStorePort::refused);
                var command = localPassWait == null ? ownership.unpreparedControl(scope)
                        : ownership.controlAfterPass(scope, true, localPassWait);
                Runnable guard = () -> { memberStorage.requireNode(); command.requireActive(); };
                try { return new StoreBackedDerivedSchemas.Command(port.forUnpreparedControl(models, node, guard), command::close); }
                catch (RuntimeException | Error failed) { command.close(); throw failed; }
            }
        }
        var live = new LivePipelines(port.desired(), port.state());
        Runnable resting = () -> {
            memberStorage.requireNode();
            if (!live.isAtRest(pipeline)) throw new io.tapstate.core.common.TapstateException(ActuationError.SCHEMA_SYNC_WHILE_RUNNING,
                    Map.of("pipeline", pipeline, "state", live.actualStateOf(pipeline).name(), "desired", live.intentOf(pipeline).name()), null);
        };
        resting.run(); var scope = port.scope(pipeline);
        var preparation = configuration.preparations().read(pipeline).orElseThrow(ThreeLayerStorePort::refused);
        if (preparation.phase() == PipelinePreparation.Phase.UNASSIGNED) {
            var models = configuration.authoringModels(scope);
            var node = context.getBean(NodeSessionLease.class).currentFence().orElseThrow(ThreeLayerStorePort::refused);
            var command = localPassWait == null ? ownership.unpreparedControl(scope)
                        : ownership.controlAfterPass(scope, true, localPassWait);
            Runnable guard = () -> {
                resting.run(); command.requireActive();
                if (!scope.equals(port.scope(pipeline)) || configuration.preparations().read(pipeline).orElseThrow(ThreeLayerStorePort::refused).phase()
                        != PipelinePreparation.Phase.UNASSIGNED) throw ThreeLayerStorePort.refused();
            };
            try { return new StoreBackedDerivedSchemas.Command(port.forUnpreparedControl(models, node, guard), command::close); }
            catch (RuntimeException | Error failed) { command.close(); throw failed; }
        }
        if (preparation.phase() != PipelinePreparation.Phase.COMPLETE) throw ThreeLayerStorePort.refused();
        var command = localPassWait == null ? ownership.control(scope)
                : ownership.controlAfterPass(scope, false, localPassWait);
        var claim = command.claim();
        Runnable guard = () -> {
            resting.run();
            if (!scope.equals(port.scope(pipeline))) throw ThreeLayerStorePort.refused();
            command.requireActive();
        };
        try { return new StoreBackedDerivedSchemas.Command(port.forControl(scope, claim, guard), command::close); }
        catch (RuntimeException | Error failed) { command.close(); throw failed; }
    }
    @Override public boolean available() {
        return active.get() && memberStorage != null && memberStorage.nodeActive()
                && context.getBean(ClusterMembershipGate.class).businessEligible();
    }
    @Override public void awaitAvailability() {
        long deadline=System.nanoTime()+Duration.ofSeconds(30).toNanos();
        while(!available()) {
            original.requireBusiness();memberStorage.requireNode();
            if(System.nanoTime()-deadline>=0 || Thread.currentThread().isInterrupted())throw StorageRuntime.unavailable();
            java.util.concurrent.locks.LockSupport.parkNanos(Duration.ofMillis(25).toNanos());
        }
        original.requireBusiness();memberStorage.requireNode();
    }
    void refreshImportedSecrets(Set<String> ids) {
        if (!active.get()) return;
        var artifacts = context.getBean(ArtifactStore.class);
        if (!(artifacts instanceof SecretTrackingArtifactStore tracked)) throw new IllegalStateException("native artifact tracking is not installed");
        tracked.refreshLoaded(ids);
    }
    ApplyService importValidation() {
        if (!available()) throw StorageRuntime.unavailable();
        return context.getBean(ApplyService.class);
    }
    NativePipelineRecovery pipelineRecovery() {
        if(!available())throw StorageRuntime.unavailable();return context.getBean(NativePipelineRecovery.class);
    }
    NativeSharedSrsRecovery sharedRecovery() {
        if(!available())throw StorageRuntime.unavailable();return context.getBean(NativeSharedSrsRecovery.class);
    }
    StorePort statusStore() { if (!available()) throw StorageRuntime.unavailable(); return port; }
    DefaultSourceVerification.Verification applicationDataVerification(MongoConfigurationDomain.StorageStatusRead storage) {
        if (!available()) return DefaultSourceVerification.Verification.unknown();
        try {
            original.requireBusiness();
            if (!storage.setup().binding().filter(original.binding()::equals).isPresent())
                return DefaultSourceVerification.Verification.unknown();
            return context.getBean(DefaultSourceVerification.class).snapshot(storage.defaultSource());
        } catch (io.tapstate.core.common.TapstateException unavailable) {
            return DefaultSourceVerification.Verification.unknown();
        }
    }
    private boolean captureRecoveryPinned(PipelineIntentScope scope) {
        original.requireBusiness();
        return configuration.cacheRecoveries().readForCaptureStartup(scope.pipelineId())
                .filter(value -> value.targetScope().equals(scope)).isPresent();
    }

    @Override public HandlerExecutionChain handlerFor(HttpServletRequest request) throws Exception {
        if (!active.get()) return null;
        for (var mapping : handlers) {
            var handler = mapping.getHandler(request); if (handler != null) return handler;
        }
        return null;
    }

    @Override public void beforeOrderlyClose() {
        if (root.mode() != StorageBinding.Mode.OP || context == null) return;
        var captures = context.getBeanFactory().getSingleton("pipelineCaptureCoordinator");
        if (!(captures instanceof ScopedPipelineCaptureCoordinator coordinator)) return;
        var owners = ShutdownOwners.capture(context);
        if (nodeEngineAlerts != null) nodeEngineAlerts.orderlyShutdown();
        active.set(false);
        long deadline = ShutdownAwait.deadline();
        ShutdownAwait.stage("OP capture drain", () -> {
            if (owners.driver() != null) owners.driver().stopForShutdown();
            if (owners.pipelines() != null) owners.pipelines().stopForShutdown();
            // The planning scheduler must not keep polling a fenced host during reader shutdown.
            var alerts = alertRuntime.get();
            if (alerts != null) alerts.close();
            if (owners.driver() != null) owners.driver().awaitStopped(deadline);
            if (owners.pipelines() != null) owners.pipelines().awaitStopped(deadline);
            coordinator.closeForOrderlyStop(deadline);
        });
    }

    @Override public void close() { close(ShutdownAwait.deadline()); }
    void close(long deadline) {
        shutdown.complete(deadline, () -> closeOwned(deadline));
    }
    private void closeOwned(long deadline) {
        if (nodeEngineAlerts != null) nodeEngineAlerts.orderlyShutdown();
        active.set(false); handlers = List.of();
        boolean retrying = shutdownOwners != null;
        var owners = shutdownOwners;
        if (owners == null) {
            owners = ShutdownOwners.capture(context);
            // Spring removes its singletons on close. Retain them until cleanup has succeeded.
            if (context != null) shutdownOwners = owners;
        }

        boolean drained = false;
        try {
            var retained = owners;
            ShutdownAwait.stage("business worker drain", () -> drainWorkers(retained, deadline));
            drained = true;
        } finally {
            if (!drained) stopMemberAfterFailedClose(owners);
        }

        if (memberStop.get() != null) {
            var stopping = startMemberStop(owners);
            ShutdownAwait.future(stopping.result(), Math.min(deadline, stopping.deadline()));
        }
        closeWorkerResources(owners.member(), retrying);
        shutdownOwners = null;
    }

    void stopMemberAfterFailedClose() {
        stopMemberAfterFailedClose(ShutdownOwners.capture(context));
    }

    private void stopMemberAfterFailedClose(ShutdownOwners owners) {
        if (owners.member() == null) return;
        try {
            var stop = startMemberStop(owners);
            ShutdownAwait.future(stop.result().handle((ignored, failure) -> null), stop.deadline());
        } catch (RuntimeException failed) {
            // The fallback must never replace the worker failure or close resources used by live workers.
            org.slf4j.LoggerFactory.getLogger(NativeBusinessContext.class).warn("Member stop during failed shutdown did not complete", failed);
        }
    }

    private MemberStop startMemberStop(ShutdownOwners owners) {
        var stop = memberStop.updateAndGet(previous ->
                previous == null || previous.result().isCompletedExceptionally() ? new MemberStop() : previous);
        stop.start(owners);
        return stop;
    }

    private record MemberStop(java.util.concurrent.CompletableFuture<Void> result, AtomicBoolean started, long deadline) {
        MemberStop() {
            this(new java.util.concurrent.CompletableFuture<>(), new AtomicBoolean(),
                    System.nanoTime() + Duration.ofSeconds(7).toNanos());
        }

        void start(ShutdownOwners owners) {
            if (started.compareAndSet(false, true)) {
                result.completeAsync(() -> {
                    ShutdownAwait.stage("member and node-session close", () -> stopMember(owners.member(), owners.lease()));
                    return null;
                }, Thread::startVirtualThread);
            }
        }
    }

    private void drainWorkers(ShutdownOwners owners, long deadline) {
        var pipelines = owners.pipelines();
        var periodic = owners.periodic();
        var convergence = owners.convergence();
        var observationWrites = owners.observationWrites();
        var alerts = alertRuntime.get();
        var initial = initialTestCaller.get();
        var drain = new ArrayList<Runnable>();
        var driver = owners.driver();
        if (driver != null) drain.add(driver::stopForShutdown);
        if (pipelines != null) drain.add(pipelines::stopForShutdown);
        if (convergence != null) drain.add(convergence::close);
        if (periodic != null) drain.add(periodic::close);
        if (nodeEngineAlerts != null) {
            drain.add(nodeEngineAlerts::close);
            drain.add(() -> nodeEngineAlerts.awaitStopped(deadline));
        }
        if (storageInspection != null) {
            drain.add(storageInspection::close);
            drain.add(() -> storageInspection.awaitStopped(deadline));
        }
        var rtt = cacheRttMonitor.get();
        if (rtt != null) {
            drain.add(rtt::close);
            drain.add(() -> rtt.awaitStopped(deadline));
        }
        if (alerts != null) {
            drain.add(alerts::close);
            drain.add(() -> alerts.awaitStopped(deadline));
        }
        if (driver != null) drain.add(() -> driver.awaitStopped(deadline));
        if (pipelines != null) drain.add(() -> pipelines.awaitStopped(deadline));
        if (convergence != null) drain.add(() -> convergence.awaitStopped(deadline));
        if (periodic != null) drain.add(() -> periodic.awaitStopped(deadline));
        if (observationWrites != null) drain.add(observationWrites::close);
        if (initial != null) drain.add(initial::interrupt);
        ShutdownAwait.all(drain);
    }

    private void closeWorkerResources(HazelcastInstance member, boolean retrying) {
        var cleanup = new ArrayList<Runnable>();
        if (payloadCleanup != null) cleanup.add(() -> { payloadCleanup.close(); payloadCleanup = null; });
        if (memberStorage != null) cleanup.add(memberStorage::close);
        if (context != null) cleanup.add(context::close);
        if (member != null) cleanup.add(() -> {
            if (retrying) stopMember(member, null);
            else requireStopped(member);
        });
        ShutdownAwait.all(cleanup);
    }

    private static void stopMember(HazelcastInstance member, NodeSessionLease lease) {
        if (lease != null) lease.close();
        if (member.getLifecycleService().isRunning()) member.shutdown();
        requireStopped(member);
    }

    private static void requireStopped(HazelcastInstance member) {
        if (member.getLifecycleService().isRunning()) throw StorageRuntime.unavailable();
    }

    private record ShutdownOwners(PipelineActuationOwnership pipelines, PeriodicObservations periodic,
            PipelineConvergences convergence, ProcessObservationWriter observationWrites, HazelcastInstance member,
            NodeSessionLease lease, ConvergenceDriver driver) {
        static ShutdownOwners capture(GenericApplicationContext context) {
            if (context == null) return new ShutdownOwners(null, null, null, null, null, null, null);
            var beans = context.getBeanFactory();
            return new ShutdownOwners(
                    (PipelineActuationOwnership) beans.getSingleton("pipelineActuationOwnership"),
                    (PeriodicObservations) beans.getSingleton("periodicObservations"),
                    (PipelineConvergences) beans.getSingleton("pipelineConvergences"),
                    (ProcessObservationWriter) beans.getSingleton("processObservationWriter"),
                    (HazelcastInstance) beans.getSingleton("hazelcastMember"),
                    (NodeSessionLease) beans.getSingleton("nodeSessionLease"),
                    (ConvergenceDriver) beans.getSingleton("convergenceDriver"));
        }
    }

    static final class ChildOnly implements Condition {
        @Override public boolean matches(ConditionContext context, org.springframework.core.type.AnnotatedTypeMetadata metadata) {
            return context.getBeanFactory() != null && context.getBeanFactory().containsSingleton("nativeBusinessContext");
        }
    }

    @Configuration(proxyBeanMethods = false)
    @Conditional(ChildOnly.class)
    @EnableScheduling
    @org.springframework.boot.context.properties.EnableConfigurationProperties({MetricsExportProperties.class,AlertRetentionSettings.class})
    static class Wiring {
        @Bean NativeJoinTargetApplications joinTargetApplications(NativeBusinessContext owner, AuditGate audit,
                PipelineActuationOwnership ownership, ArtifactStore artifacts) {
            return new NativeJoinTargetApplications(audit,
                    id -> owner.modelCommand(id, ownership, true, Duration.ofSeconds(5)), artifacts,
                    owner.parent.getEnvironment().getProperty("tapstate.join.target-public-key"));
        }

        @Bean StoreBackedDerivedSchemas nativeDerivedSchemas(NativeBusinessContext owner, AuditGate audit,
                PipelineActuationOwnership ownership) {
            return new StoreBackedDerivedSchemas(owner.port, audit, new StoreBackedDerivedSchemas.Commands() {
                @Override public StoreBackedDerivedSchemas.Command bind(String pipeline) {
                    return owner.modelCommand(pipeline, ownership);
                }
                @Override public StoreBackedDerivedSchemas.Command bindPublication(String pipeline) {
                    return owner.modelCommand(pipeline, ownership, true);
                }
            });
        }
        @Bean io.tapstate.control.core.RetrySettingsService retrySettingsService(RetrySettingsStore store, AuditGate audit) {
            return new io.tapstate.control.core.RetrySettingsService(store, audit);
        }

        @Bean SrsStores nativeSrsStores(NativeBusinessContext owner) {
            return owner.original.cache().runtimeSrs(owner.original.preparation().businessScope(), owner.original::requireBusiness);
        }
        @Bean SrsLogStore srsLogStore(SrsStores stores) { return stores.log(); }
        @Bean WorkloadClaimStore workloadClaimStore(NativeBusinessContext owner) {
            return ObservedWorkloadClaims.observe(owner.port.workloadClaims(),(write,failure)->{
                Object observer=owner.context==null?null:owner.context.getBeanFactory().getSingleton("builtinResourceSignals");
                if(observer instanceof BuiltinResourceSignals signals)signals.cacheOperation(write,failure);
            });
        }
        @Bean ClusterProperties.WorkloadLeases workloadLeases(NativeBusinessContext owner, ClusterProperties cluster,
                CloudRuntimeSettings cloud) {
            return cluster.workloadLeases(cloud.cloud(), owner.original.binding().mode() == StorageBinding.Mode.OP);
        }
        @Bean MemberStorage memberStorage(NativeBusinessContext owner, ClusterProperties cluster, WorkloadClaimStore claims,
                SrsStores sources, ClusterProperties.WorkloadLeases leases) {
            owner.memberStorage = new NativeMemberStorage(owner.original, owner.configuration, cluster, claims, sources, leases);
            return owner.memberStorage;
        }
        @Bean ClusterMembershipStore clusterMembershipStore(NativeBusinessContext owner) {
            var read = owner.port.clusterMembership();
            return new ClusterMembershipStore() {
                private ClusterMembershipStore writer() {
                    owner.memberStorage.requireNode();
                    var node = owner.context.getBean(NodeSessionLease.class).currentFence().orElseThrow(ThreeLayerStorePort::refused);
                    return owner.original.cache().clusterMembership(owner.original.preparation().businessScope(), node, owner.memberStorage::requireNode);
                }
                @Override public Optional<ClusterMembership> read(String id) { return read.read(id); }
                @Override public Observation observe(String id, List<NativeMember> local, boolean completeSample) {
                    return read.observe(id, local, completeSample);
                }
                @Override public ClusterMembership createIfAbsent(String id, Set<String> nodes) { return writer().createIfAbsent(id, nodes); }
                @Override public Optional<ClusterMembership> compareAndSet(String id, long revision, Set<String> nodes) { return writer().compareAndSet(id, revision, nodes); }
                @Override public void publishNativeView(ClusterMembership membership, List<NativeMember> members, Duration ttl) {
                    writer().publishNativeView(membership, members, ttl);
                }
            };
        }
        @Bean ClusterWorkloadClaims clusterWorkloadClaims(WorkloadClaimStore claims, ClusterMembershipGate membership) {
            return new ClusterWorkloadClaims(claims, membership);
        }
        @Bean SnapshotBuffer snapshotBuffer() { return new SnapshotBuffer(); }
        @Bean Engine engine(HazelcastInstance member) { return new Engine(member); }
        @Bean(destroyMethod = "close") ValidationMemberResources.Member validationMemberResourceScope(
                ValidationMemberResources resources, NativeBusinessContext owner, HazelcastInstance member) {
            var local = member.getCluster().getLocalMember();
            return resources.bind(owner.original.preparation().businessScope().clusterId(),
                    local.getAttribute(ClusterMembershipGate.NODE_ID_ATTRIBUTE), local.getAttribute(ClusterMembershipGate.BOOT_ID_ATTRIBUTE),
                    member.getConfig().getJetConfig().getCooperativeThreadCount(), owner.memberStorage::requireNode);
        }
        @Bean NativeValidationMetadata nativeValidationMetadata(NativeBusinessContext owner,ValidationMemberResources.Member resources,
                ConnectorProvisioner provisioner,Clock clock){
            return new NativeValidationMetadata(owner.configuration,resources,provisioner,clock,owner.port::schemas);
        }
        @Bean @Lazy io.tapstate.control.core.ValidationConfigurationService validationConfigurationService(NativeBusinessContext owner,
                io.tapstate.runtime.probe.ValidationEvaluationProbe evaluations,io.tapstate.control.core.AuditGate audit,Clock clock,
                NativeValidationStartCoordinator coordinator,MemoryValidationSchedules observations){
            var entry=coordinator.context();var origin=new io.tapstate.spi.store.ValidationScheduleObservations.Origin(entry.node(),entry.boot(),entry.member(),entry.incarnation());
            return new io.tapstate.control.core.ValidationConfigurationService(owner.configuration.clusterId(),
                    owner.configuration.validationTasks(owner.memberStorage::requireNode),evaluations,new ValidationScheduleCalculator(),audit,clock,
                    new io.tapstate.control.core.ValidationConfigurationService.Dependencies(entry,observations.view(origin),coordinator::permissionOwnerLease,
                            owner.configuration.validationReports(owner.memberStorage::requireNode),coordinator::stop,
                            coordinator::closedPermissionDrained));
        }
        @Bean io.tapstate.runtime.probe.ValidationEvaluationProbe validationEvaluationProbe(NativeValidationMetadata metadata,org.springframework.beans.factory.ObjectProvider<NativeValidationStartCoordinator> controls){
            return new NativeValidationEvaluation(metadata,()->controls.getObject().context());
        }
        @Bean @Lazy io.tapstate.control.core.ValidationReportService validationReportService(NativeBusinessContext owner,
                io.tapstate.core.validation.ValidationMetadataBudget budget){
            return new io.tapstate.control.core.ValidationReportService(owner.configuration.validationReports(owner.memberStorage::requireNode),
                    budget, () -> owner.configuration.validationTasks(owner.memberStorage::requireNode));
        }
        @Bean(destroyMethod="close") @Lazy NativeValidationStartCoordinator nativeValidationStartCoordinator(NativeBusinessContext owner,HazelcastInstance member,
                ValidationOwnerRouter router,ValidationMemberResources.Member resources,ValidationMemberResources process,Clock clock,
                NativeValidationOwnerReservations owners){
            return new NativeValidationStartCoordinator(member,owner.configuration,router,resources,process,
                    owner.memberStorage::requireNode,Duration.ofSeconds(12),clock,owners::observeOwner);
        }
        @Bean(destroyMethod="close") NativeValidationAlertFacts nativeValidationAlertFacts(NativeBusinessContext owner,
                io.tapstate.core.logging.SecretRedactor redactor){
            return new NativeValidationAlertFacts(owner.configuration,owner.memberStorage::requireNode,redactor);
        }
        @Bean(destroyMethod="close") @Lazy NativeValidationScheduler nativeValidationScheduler(NativeBusinessContext owner,
                ValidationMemberResources.Member resources,ValidationMemberResources process,org.springframework.beans.factory.ObjectProvider<NativeValidationStartCoordinator> coordinators,
                MemoryValidationSchedules observations,Clock clock,NativeValidationAlertFacts alerts){
            return new NativeValidationScheduler(owner.configuration,resources,process,coordinators::getObject,observations,clock,
                    new ValidationScheduleCalculator(),owner.memberStorage::requireNode,System::nanoTime,alerts);
        }
        @Bean @Lazy io.tapstate.runtime.probe.ValidationStartProbe validationStartProbe(NativeValidationStartCoordinator coordinator){return coordinator::start;}
        @Bean @Lazy io.tapstate.runtime.probe.ValidationProgressProbe validationProgressProbe(NativeValidationStartCoordinator coordinator){return coordinator::read;}
        @Bean @Lazy io.tapstate.runtime.probe.ValidationStopProbe validationStopProbe(NativeValidationStartCoordinator coordinator){return coordinator::stop;}
        @Bean @Lazy io.tapstate.control.core.ValidationExecutionService validationExecutionService(io.tapstate.runtime.probe.ValidationStartProbe starts,
                io.tapstate.runtime.probe.ValidationProgressProbe progress,io.tapstate.runtime.probe.ValidationStopProbe stops,io.tapstate.control.core.AuditGate audit){
            return new io.tapstate.control.core.ValidationExecutionService(starts,progress,stops,audit);
        }
        @Bean(destroyMethod = "close") NativeValidationOwnerReservations nativeValidationOwnerReservations(
                NativeBusinessContext owner, HazelcastInstance member, NodeSessionLease node, ClusterMembershipGate membership,
                ValidationMemberResources.Member resources, ValidationMemberResources process, ValidationOwnerTimers timers, ClusterProperties cluster,
                Engine engine,ValidationPipelineInitials initials,NativeValidationMetadata metadata, NativeValidationAlertFacts alerts) {
            return new NativeValidationOwnerReservations(member, owner.configuration, owner.original.cache(), owner.original.preparation().businessScope(),
                    () -> node.currentFence().orElseThrow(ThreeLayerStorePort::refused), membership, resources, process, timers,
                    owner.memberStorage::requireNode, cluster.getWorkloadClaimTtl(), cluster.getWorkloadClaimRenewInterval(),
                    new NativeValidationStartup(engine,initials,owner.configuration,owner.original.cache(),owner.original.preparation().businessScope(),owner.memberStorage::requireNode,metadata),alerts);
        }
        @Bean(destroyMethod = "close") ValidationOwnerRouter validationOwnerRouter(HazelcastInstance member, NodeSessionLease node,
                ClusterMembershipGate membership, NativeValidationOwnerReservations owners, NativeBusinessContext owner,
                NativeValidationRuns runs,io.tapstate.runtime.engine.validation.ValidationProcessorRegistry processors,
                ValidationMemberResources process,NativeValidationFullJob.Factory factory) {
            return new ValidationOwnerRouter(member, membership, () -> node.currentFence().orElseThrow(ThreeLayerStorePort::refused),
                    owners::readOwner, owners,new NativeValidationCommands(owners,runs,member,processors,process,factory),owner.memberStorage::requireNode, Duration.ofSeconds(5),System::nanoTime,owners::readPreparedOwner);
        }
        @Bean(destroyMethod="close") io.tapstate.runtime.engine.validation.ValidationProcessorRegistry validationProcessorRegistry(HazelcastInstance member,NativeBusinessContext owner) {
            return new io.tapstate.runtime.engine.validation.ValidationProcessorRegistry(member,owner.memberStorage::requireNode);
        }
        @Bean(destroyMethod="close") NativeValidationRuns nativeValidationRuns(NativeValidationOwnerReservations owners,ValidationMemberResources.Member resources,
                ValidationMemberResources process,ValidationOwnerTimers timers,Clock clock,io.tapstate.core.logging.SecretRedactor redactor,
                Engine engine, ValidationPipelineInitials initials) {
            return new NativeValidationRuns(owners,resources,process,timers,clock,redactor,new ValidationMonitor(engine,initials,clock));
        }
        @Bean NativeValidationFullJob.Factory nativeValidationFullPlans(ConnectorProvisioner provisioner,Clock clock){
            return new NativeValidationPdkPlans(provisioner,clock);
        }
        @Bean(destroyMethod="close") NativeValidationReportHistory nativeValidationReportHistory(NativeBusinessContext owner,
                NodeSessionLease node,ValidationMemberResources.Member resources,ValidationMemberResources process,
                NativeValidationOwnerReservations owners,Clock clock){
            return new NativeValidationReportHistory(owner.configuration,owner.original.cache(),owner.original.preparation().businessScope(),
                    ()->node.currentFence().orElseThrow(ThreeLayerStorePort::refused),owner.memberStorage::requireNode,resources,process,owners,clock);
        }
        @Bean(destroyMethod = "close") ExecutionAuthorization executionAuthorization(HazelcastInstance member, NativeBusinessContext owner) {
            return owner.memberStorage.authorization();
        }
        @Bean(destroyMethod = "close") SnapshotLoadReceipts snapshotLoadReceipts(HazelcastInstance member,
                NativeBusinessContext owner,ExecutionAuthorization authorization) {
            return new SnapshotLoadReceipts(member,owner.memberStorage::requireNode,authorization);
        }
        @Bean(destroyMethod = "close") ValidationPipelineInitials validationPipelineInitials(HazelcastInstance member,
                NativeBusinessContext owner, ExecutionAuthorization authorization, Engine engine,
                ProcessObservationWriter observationWriter) {
            var history = new InitialLoadHistory(member, engine, owner.original.cache(), observationWriter, authorization);
            return new ValidationPipelineInitials(member, owner.original.preparation().businessScope(),
                    owner.memberStorage::requireNode, authorization, history);
        }
        @Bean PipelineActuationOwnership pipelineActuationOwnership(HazelcastInstance member,
                NativeBusinessContext owner, ClusterProperties cluster, ClusterMembershipGate membership, ClusterWorkloadClaims claims,
                CloudRuntimeSettings cloud, ClusterProperties.WorkloadLeases leases) {
            Object held = member.getUserContext().get(HazelcastConfiguration.NODE_SESSION_CONTEXT_KEY);
            if (!(held instanceof WorkloadClaim node)) throw ThreeLayerStorePort.refused();
            if (leases == ClusterProperties.WorkloadLeases.NODE_BACKED) {
                return PipelineActuationOwnership.nodeBacked(owner.original.preparation().businessScope(),
                        WorkloadClaimFence.from(node), membership, claims, cluster.pipelineClaimTtl(cloud.cloud()),
                        cluster.pipelineClaimRenewInterval(cloud.cloud()), System::nanoTime);
            }
            var ownership = PipelineActuationOwnership.scoped(owner.original.preparation().businessScope(), node.owner(), membership, claims,
                    cluster.pipelineClaimTtl(cloud.cloud()), cluster.pipelineClaimRenewInterval(cloud.cloud()), System::nanoTime);
            if (!cloud.cloud() && cluster.getProfile() == ClusterProperties.Profile.SINGLE) {
                owner.memberStorage.authorization().useLocalWriterLease(ownership::hasLocalWriterLease);
            }
            return ownership;
        }
        @Bean(destroyMethod = "close") ActuationClaimRenewer actuationClaimRenewer(PipelineActuationOwnership ownership, ClusterProperties cluster,
                CloudRuntimeSettings cloud, ClusterProperties.WorkloadLeases leases) {
            return leases == ClusterProperties.WorkloadLeases.NODE_BACKED ? ActuationClaimRenewer.inactive()
                    : new ActuationClaimRenewer(ownership, cluster.pipelineClaimRenewInterval(cloud.cloud()));
        }
        @Bean CaptureOwnership captureOwnership(HazelcastInstance member, ClusterProperties cluster,
                ClusterMembershipGate membership, ClusterWorkloadClaims claims, ClusterProperties.WorkloadLeases leases) {
            Object held = member.getUserContext().get(HazelcastConfiguration.NODE_SESSION_CONTEXT_KEY);
            if (!(held instanceof WorkloadClaim node)) throw ThreeLayerStorePort.refused();
            return new CaptureOwnership(node.key().clusterId(), node.owner(), membership, claims, cluster.getWorkloadClaimTtl(),
                    leases == ClusterProperties.WorkloadLeases.NODE_BACKED ? WorkloadClaimFence.from(node) : null);
        }
        @Bean PipelineFirstStatePreparer pipelineFirstStatePreparer(NativeBusinessContext owner, NodeSessionLease node,
                ClusterProperties cluster, Clock clock) {
            var scope = owner.original.preparation().businessScope();
            return new PipelineFirstStatePreparer(scope, owner.configuration.preparations(),
                    owner.original.cache().admittedPipelinePreparations(scope, owner.memberStorage::requireNode), node::currentFence,
                    owner.memberStorage::requireNode, clock, cluster.getWorkloadClaimTtl());
        }
        @Bean(destroyMethod = "close") ValidationCaptureObservations validationCaptureObservations(
                HazelcastInstance member, ClusterProperties cluster) {
            return new DataPlaneActuationConfiguration().validationCaptureObservations(member, cluster);
        }
        @Bean(destroyMethod = "close") NativeSrsCaptureRunUnit nativeSrsCaptureRunUnit(NativeBusinessContext owner, SrsStores sources,
                HazelcastInstance member, ValidationCaptureObservations observations,
                @org.springframework.beans.factory.annotation.Qualifier("sharedCdcBeforeReader")
                @org.springframework.lang.Nullable java.util.function.Consumer<io.tapstate.spi.capture.CaptureConfig> beforeReader) {
            return new NativeSrsCaptureRunUnit(owner.original.preparation().businessScope(), sources, member,
                    observations, beforeReader);
        }
        @Bean io.tapstate.control.core.ConnectorUsageQuery pipelineConnectorUsage(NativeBusinessContext owner, PipelineConnectorExecutions executions) {
            return new PipelineConnectorUsage(owner.configuration.intents(), owner.configuration.drafts(),
                    owner.original::requireBusiness, executions);
        }

        @Bean PipelineConnectorExecutions pipelineConnectorExecutions(NativeBusinessContext owner,
                ConnectorProvisioner connectors, ClusterProperties cluster) {
            return new PipelineConnectorExecutions(owner.configuration.intents(), owner.configuration.capturePreparations(),
                    owner.configuration.requiredNotes(), owner.memberStorage.sourceViews(), connectors, owner::captureRecoveryPinned,
                    cluster.getWorkloadClaimTtl(), System::nanoTime,
                    owner.original.cache().capturePreparations(owner.original.preparation().businessScope(), owner.memberStorage::requireNode),
                    id -> owner.configuration.retainedCaptureSourceBinding(id).map(io.tapstate.spi.store.SourceBindingSnapshot::identity),
                    (scope, guard) -> owner.original.cache().retainedSourceRoutes(scope, guard).directChannels().stream()
                            .map(channel -> channel.context().sourceId()).collect(java.util.stream.Collectors.toSet()));
        }
        @Bean(destroyMethod = "close") PipelineCaptureCoordinator pipelineCaptureCoordinator(NativeBusinessContext owner,
                NodeSessionLease node, ExecutionAuthorization authorization, CaptureOwnership ownership, ClusterProperties cluster,
                NativeSrsCaptureRunUnit runtime, SnapshotBuffer buffer, ConnectorProvisioner connectors, Clock clock, SnapshotLoadReceipts boundedLoads,BuiltinResourceSignals signals,
                PipelineConnectorExecutions connectorExecutions, HazelcastInstance member, NativeSrsReplicaCoordinator replicas) {
            var scope = owner.original.preparation().businessScope();
            var coordinator = new ScopedPipelineCaptureCoordinator(new ScopedPipelineCaptureCoordinator.Stores(scope, owner.original.cache(),
                    owner.memberStorage.sourceViews(), owner.configuration.capturePreparations(),
                    owner.original.cache().capturePreparations(scope, owner.memberStorage::requireNode), owner.configuration.requiredNotes(),owner::captureRecoveryPinned,boundedLoads,
                    owner.configuration.rebuilds().guardedBy(owner.memberStorage::requireNode)::completedFull),
                    new ScopedPipelineCaptureCoordinator.Execution(node::currentFence, authorization, ownership,
                            cluster.getWorkloadClaimRenewInterval(), owner.memberStorage::requireNode, clock), runtime, buffer, connectors).withSourceOperations(owner.configuration.artifacts()::sourceBinding, signals::source)
                    .withSharedStartupSourceIdentities(owner.configuration::retainedCaptureSourceBinding)
                    .withConnectorExecutions(connectorExecutions)
                    .withReplicas(replicas)
                    .withLogJobs(member)
                    .withSavedSources(owner.configuration.artifacts(), owner.port.schemas())
                    .withBoundedPdkDeliveries(cluster.getProfile() != ClusterProperties.Profile.SINGLE)
                    .withReadRetries(new RetryPolicies(owner.configuration.retrySettings())::policy);
            if (owner.root.mode() == StorageBinding.Mode.OP)
                coordinator.withOrderlyCaptureShutdown(new io.tapstate.adapters.pdk.PdkCapturePort.HostShutdown());
            owner.port.attachSrsCapture(coordinator);
            return coordinator;
        }
        @Bean(destroyMethod = "close") NativeSrsReplicaCoordinator nativeSrsReplicaCoordinator(NativeBusinessContext owner,
                HazelcastInstance member, ConnectorProvisioner connectors) {
            var replicas = new NativeSrsReplicaCoordinator(owner.configuration, owner.original, owner.port, member, connectors,
                    owner.original::requireBusiness);
            var cache = owner.original.cache();
            var scope = owner.original.preparation().businessScope();
            var health = new ScopedSrsReplicaHealth(member, scope, cache.workloadClaims(scope), replicas::requireLocalHealthy);
            replicas.withHealthRouting(health);
            member.getUserContext().put(ScopedSrsReplicaHealth.CONTEXT, health);
            member.getUserContext().put(ScopedNestReplicaLookups.STORES, (ScopedNestReplicaLookups.OpenStores) (expected, active) ->
                    new ScopedNestReplicaLookups.Stores(cache.srsReplicaControls(expected, active),
                            cache.srsReplicaLookup(expected, active), health::requireNestHealthy));
            owner.port.attachSrsReplicas(replicas);
            return replicas;
        }
        @Bean(destroyMethod="close") NativeValidationCaptureRoutes nativeValidationCaptureRoutes(NativeBusinessContext owner,
                HazelcastInstance member,PipelineCaptureCoordinator captures,ExecutionAuthorization authorization,ValidationMemberResources.Member resources){
            if(!(captures instanceof ScopedPipelineCaptureCoordinator nativeCaptures))throw ThreeLayerStorePort.refused();
            return new NativeValidationCaptureRoutes(member,owner.original.preparation().businessScope(),nativeCaptures,owner.memberStorage::requireNode,authorization::require,resources);
        }
        @Bean(destroyMethod="close") NativeValidationCaptureRegistrar nativeValidationCaptureRegistrar(NativeBusinessContext owner,
                NativeValidationCaptureRoutes routes,ValidationCaptureObservations observations,ValidationMemberResources.Member resources,
                ValidationMemberResources process,ValidationOwnerTimers timers,ExecutionAuthorization authorization){
            var authority=new NativeValidationCaptureAuthority(owner.configuration,owner.original.cache(),owner.original.preparation().businessScope(),
                    owner.memberStorage.sourceViews(),authorization,owner.memberStorage::requireNode);
            return new NativeValidationCaptureRegistrar(authority,routes::readPaid,observations,resources,process,timers);
        }
        @Bean NativePipelineRecovery nativePipelineRecovery(NativeBusinessContext owner,PipelineFirstStatePreparer preparer,
                ConnectorProvisioner connectors,Engine engine,PipelineCaptureCoordinator captures,ExecutionAuthorization authorization) {
            return new NativePipelineRecovery(owner.configuration,owner.original.preparation(),owner.port,preparer,
                    connectors,engine,captures,authorization,owner.original::requireActive,owner::available,owner.original.cache());
        }
        @Bean io.tapstate.core.lifecycle.ParallelismBudget parallelismBudget(org.springframework.core.env.Environment environment) {
            return new DataPlaneActuationConfiguration().parallelismBudget(
                    environment.getProperty("tapstate.execution.max-local-parallelism", Integer.class, 16),
                    environment.getProperty("tapstate.execution.max-connector-instances-per-member", Integer.class, 8),
                    environment.getProperty("tapstate.execution.max-buffered-records-per-member", Long.class, 262144L),
                    environment.getProperty("tapstate.execution.max-blocking-processors-per-member", Integer.class, 128));
        }
        @Bean DagSource dagSource(NativeBusinessContext owner, NestSettings nests, ConnectionTester tester, HazelcastInstance member,
                CloudRuntimeSettings cloud, ParallelismBudget budget, ConnectorProvisioner connectors, ArtifactStore artifacts, SnapshotLoadReceipts boundedLoads,NativePipelineRecovery recovery, ValidationPipelineInitials initialLoads, PipelineConnectorExecutions connectorExecutions, SnapshotBuffer buffer) {
            var source = StoreBackedDagSource.scopedRoot(owner.port, nests, StoreReachability.probing(tester, Duration.ofSeconds(10)),
                    SourcePlacement.on(member.getCluster().getLocalMember().getAddress()), cloud.cloud(),
                    () -> ClusterMembershipGate.dataMembers(member), budget, owner.configuration.requiredNotes(), connectors, artifacts,owner::captureRecoveryPinned,boundedLoads::forRun,recovery.capturedStartGuard(owner::prepareRetainedSwitch)).observedInitialLoads(initialLoads::decorate).withRuntimeBindings(connectorExecutions, owner.original.binding().defaultSourceId());
            if (member.getCluster().getLocalMember().getAttribute(ClusterMembershipGate.PROFILE_HASH_ATTRIBUTE) != null)
                source.withCapacitySizing(new DagCapacityInspection.Sizing(member.getConfig().getJetConfig().getCooperativeThreadCount(),
                        member.getConfig().getRingbufferConfigs().get("srs.*").getCapacity(), buffer.capacity(),
                        java.util.OptionalLong.of(io.tapstate.adapters.pdk.PdkCapturePort.boundedStagingRecordsPerSource())));
            return source;
        }
        @Bean(destroyMethod = "close") BoundedPipelinePreviewExecutor boundedPipelinePreviewExecutor(StorePort store, ConnectorProvisioner connectors,
                HazelcastInstance member, NestSettings nests, Clock clock) {
            return new BoundedPipelinePreviewExecutor(store, connectors, member, nests, clock);
        }
        @Bean io.tapstate.spi.store.ClusterCapacityStore clusterCapacityStore(NativeBusinessContext owner) {
            return owner.original.cache().clusterCapacity(owner.original.preparation().businessScope());
        }
        @Bean io.tapstate.spi.store.ClusterRecoveryStore clusterRecoveryStore(NativeBusinessContext owner) {
            return owner.original.cache().clusterRecovery(owner.original.preparation().businessScope(), owner.original::requireBusiness);
        }
        @Bean HazelcastExecutionPlans executionPlans(HazelcastInstance member) { return new HazelcastExecutionPlans(member); }
        @Bean EngineLifecycleActuator lifecycleActuator(NativeBusinessContext owner, Engine engine, DagSource dags,
                PipelineCaptureCoordinator captures, PipelineActuationOwnership ownership, HazelcastExecutionPlans plans,
                HazelcastInstance member, Clock clock) {
            return new EngineLifecycleActuator(engine, dags, captures, owner.port.operatorStateStores().defaultDatabase(),
                    ownership, plans, clock, new HazelcastConnectorReadiness(member, Duration.ofSeconds(60)));
        }
        @Bean ArtifactMutationService.PipelineDeletion nativePipelineDeletion(NativeBusinessContext owner,
                PipelineActuationOwnership ownership, NodeSessionLease node, Engine engine, EngineLifecycleActuator actuator,
                PipelineCaptureCoordinator captures, HazelcastInstance member, HazelcastExecutionPlans plans, ConnectorProvisioner connectors) {
            if (!(captures instanceof ScopedPipelineCaptureCoordinator nativeCaptures)) throw ThreeLayerStorePort.refused();
            HazelcastOperatorReadiness.bindRetirement(member,nativeCaptures,owner.memberStorage::requireNode);
            return new NativePipelineDeletion(owner.configuration,owner.original.cache(),owner.original.preparation().businessScope(),
                    ownership,() -> node.currentFence().orElseThrow(ThreeLayerStorePort::refused),owner.memberStorage::requireNode,
                    engine,actuator,new HazelcastOperatorReadiness(member,Duration.ofSeconds(30)),plans,connectors);
        }
        @Bean(destroyMethod = "close") NativeSharedSrsRecovery nativeSharedSrsRecovery(NativeBusinessContext owner,
                PipelineActuationOwnership ownership,NodeSessionLease node,Engine engine,EngineLifecycleActuator actuator,
                PipelineCaptureCoordinator captures,HazelcastInstance member,HazelcastExecutionPlans plans,
                ArtifactMutationService.PipelineDeletion deletion, ConnectorProvisioner connectors) {
            if(!(captures instanceof ScopedPipelineCaptureCoordinator nativeCaptures))throw ThreeLayerStorePort.refused();
            Runnable active=() -> {if(!owner.available())throw StorageRuntime.unavailable();owner.memberStorage.requireNode();};
            return new NativeSharedSrsRecovery(owner.configuration,owner.original.cache(),owner.original.preparation().authScope(),
                    ownership,() -> node.currentFence().orElseThrow(ThreeLayerStorePort::refused),active,engine,actuator,
                    new HazelcastOperatorReadiness(member,Duration.ofSeconds(30)),plans,nativeCaptures,member,connectors);
        }
        @Bean PipelinePositionService.WriteBack nativeSourcePositions(NativeBusinessContext owner,
                PipelineChains chains, LivePipelines live, AuditGate audit, PipelineActuationOwnership ownership,
                CaptureOwnership captures, NodeSessionLease node, Engine engine, EngineLifecycleActuator actuator,
                HazelcastInstance member, HazelcastExecutionPlans plans, Clock clock,
                ArtifactMutationService.PipelineDeletion retirement, PipelineCaptureCoordinator coordinator) {
            if (!(coordinator instanceof ScopedPipelineCaptureCoordinator nativeCaptures)) throw ThreeLayerStorePort.refused();
            var reading = new PipelinePositionService(chains, owner.port.meta(), owner.port.artifacts(), live, audit);
            return new NativeSourcePositionEdits(owner.configuration, owner.original.cache(), owner.original.preparation().businessScope(),
                    owner.port, reading, ownership, captures, () -> node.currentFence().orElseThrow(ThreeLayerStorePort::refused),
                    owner.memberStorage::requireNode, engine, actuator, new HazelcastOperatorReadiness(member, Duration.ofSeconds(30)), plans, clock, nativeCaptures);
        }
        @Bean RebuildAdmission rebuildAdmission(NativeBusinessContext owner, ClusterProperties cluster,
                HazelcastProperties hazelcast, PipelineActuationOwnership ownership, Engine engine,
                ClusterWorkloadClaims claims, ClusterMembershipGate membership, NodeSessionLease node) {
            if (cluster.getProfile() == ClusterProperties.Profile.SINGLE) return RebuildAdmission.never();
            return new DurableClusterRebuildAdmission(
                    owner.original.cache().clusterRecovery(owner.original.preparation().businessScope(), owner.memberStorage::requireNode),
                    cluster, membership, claims, node, ownership, engine, hazelcast.getMaximumNoHeartbeat());
        }
        @Bean PipelineConverger pipelineConverger(NativeBusinessContext owner, EngineLifecycleActuator actuator, Clock clock, RebuildAdmission admission) {
            return new PipelineConverger(owner.port.desired(), owner.port.state(), actuator, clock, admission);
        }
        @Bean ObservationPublisher observationPublisher(NativeBusinessContext owner, Engine engine, PipelineCaptureCoordinator captures, HazelcastExecutionPlans plans) {
            var readings = new RunBoundCaptureReadings(captures, pipeline -> engine.captureRun(pipeline).map(run -> {
                ConvergenceDriver.checkInterruptedPeriodicReading();
                if (!(run.operatorManifest().executionIdentity() instanceof ExecutionFence original)) throw ThreeLayerStorePort.refused();
                return original;
            }), engine::capturedRows);
            return new RuntimeConvergenceConfiguration().observationPublisher(owner.port, engine, readings, plans);
        }
        @Bean RateSampler rateSampler(NativeBusinessContext owner, MetricsHistoryProperties history) {
            return new RateSampler(owner.port.rateHistory(), history.getSampleInterval());
        }
        @Bean(destroyMethod = "close") MetricsExport metricsExport(MetricsExportProperties properties) {
            return RuntimeConvergenceConfiguration.metricsExportFor(properties);
        }
        @Bean AlertDiagnosticMessages alertDiagnosticMessages(io.tapstate.core.logging.SecretRedactor redactor) {
            return new AlertDiagnosticMessages(redactor);
        }
        @Bean BuiltinResourceSignals builtinResourceSignals(NativeBusinessContext owner,
                org.springframework.beans.factory.ObjectProvider<PipelineAlertRuntime> runtime,Clock clock,AlertDiagnosticMessages diagnostics){
            return new BuiltinResourceSignals(runtime::getObject,owner.original::binding,owner.original.preparation().authScope(),
                    owner::requireAlertHost,clock,diagnostics);
        }
        @Bean(destroyMethod = "close") NodeEngineAlertSource nodeEngineAlertSource(NativeBusinessContext owner,
                HazelcastInstance member, NodeSessionLease session, ClusterMembershipGate membership,
                PipelineAlertRuntime runtime, BuiltinResourceSignals signals, CloudRuntimeSettings cloud, Clock clock) {
            return new NodeEngineAlertSource(member, session, membership, runtime, signals, owner::requireAlertHost, clock,
                    () -> owner.configuration.alertNodeLifecycles(alertScope(owner, cloud), owner.original.binding().setup(),
                            owner::requireAlertHost),
                    fence -> {
                        var committed = membership.committed();
                        if (committed == null) throw ThreeLayerStorePort.refused();
                        var setup = owner.original.binding().setup();
                        return new io.tapstate.spi.store.AlertNodeLifecycleStore.Registration(
                                new io.tapstate.spi.store.AlertNodeLifecycleStore.Key(alertScope(owner, cloud),
                                        fence.owner().nodeId(), fence.owner().bootId()),
                                setup, owner.original.preparation().authScope(), fence,
                                member.getCluster().getLocalMember().getUuid().toString(), committed.revision());
                    });
        }
        @Bean ScopedSinkStateProvider scopedSinkResourceAlerts(NativeBusinessContext owner, HazelcastInstance member,
                PipelineAlertRuntime runtime, BuiltinResourceSignals signals) {
            var provider = ScopedSinkStateProvider.of(member);
            provider.observeOperations((run,config,slot,guard,local,startup)->{
                if (run.source() == null) return io.tapstate.spi.capture.SourceOperationObserver.NONE;
                var dependency = runtime.pipelineGuard(run.original(), guard);
                boolean transferred = false;
                try {
                    String sourceId = owner.original.binding().defaultSourceId();
                    var source = startup.monitoredSource(() -> owner.configuration.sourceBindingForSinkStartup(sourceId));
                    org.slf4j.LoggerFactory.getLogger(NativeBusinessContext.class).debug("Target monitoring identity [source={},captured={},connector={},settings={},binding={}]",source.isPresent(),run.source()!=null,
                            source.map(value->value.source().connector().equals(config.connectorId())).orElse(false),
                            source.map(value->value.source().config().equals(config.settings())).orElse(false),
                            source.map(value->run.source()!=null && run.source().matches(value)).orElse(false));
                    var observer = source.filter(s->s.source().connector().equals(config.connectorId())&&s.source().config().equals(config.settings()))
                            .filter(s->run.source()!=null && run.source().matches(s))
                            .map(s->signals.source(s,"target:"+run.original().pipelineId()+":"+run.original().scope().stateGeneration()+":"+run.node().nodeId()+":"+run.purpose()+":"+run.original().topologyRevision()+":"+slot,
                                    dependency,slot.equals("assessment")?()->{
                                        owner.memberStorage.requireNode();owner.context.getBean(ExecutionAuthorization.class).requireLocal(run.original());
                                    }:local)).orElse(io.tapstate.spi.capture.SourceOperationObserver.NONE);
                    transferred = observer != io.tapstate.spi.capture.SourceOperationObserver.NONE;
                    return observer;
                } finally {
                    if (!transferred) dependency.close();
                }
            });
            return provider;
        }
        private static io.tapstate.core.alerting.AlarmKey.Scope alertScope(NativeBusinessContext owner,CloudRuntimeSettings cloud) {
            var setup=owner.original.binding().setup();
            return cloud.cloud()?owner.parent.getBean(CloudSdkBridge.class).alertScope().orElseThrow(ThreeLayerStorePort::refused)
                    :new io.tapstate.core.alerting.AlarmKey.Scope(setup.installationId(),setup.clusterId());
        }
        @Bean(initMethod = "start",destroyMethod = "close") PipelineAlertRuntime pipelineAlertRuntime(NativeBusinessContext owner,
                PipelineActuationOwnership ownership, NodeSessionLease node, CloudRuntimeSettings cloud, Clock clock,BuiltinResourceSignals signals, MetricsExport export,AlertRetentionSettings retentions,AlertDiagnosticMessages diagnostics,
                NativeValidationAlertFacts validationFacts) {
            var types=owner.parent.getBeanProvider(AlertTypeAssembly.class).getIfAvailable(AlertTypeAssembly::builtin);
            String evaluatorId = java.util.UUID.randomUUID().toString();
            Runnable active=owner::requireAlertHost;
            var runtime = new PipelineAlertRuntime(() -> {
                active.run();
                var setup = owner.original.binding().setup();
                var scope=alertScope(owner,cloud);
                // An already bound Cloud cluster can retry preparation with the alert worker.
                CloudConfigurationInitialization.resumeAlertStorage(owner.configuration, setup, cloud);
                var deployment = cloud.cloud() ? io.tapstate.core.alerting.AlertChannelPolicy.Deployment.CLOUD_MANAGED
                        : io.tapstate.core.alerting.AlertChannelPolicy.Deployment.ON_PREM;
                var catalog=types.catalog();var retention=retentions.resolve(deployment);
                var managedBinding = cloud.cloud() ? AlertNotificationPlanner.managedBinding(cloud.baseUrl(),scope,setup) : null;
                var route = cloud.cloud() ? new io.tapstate.core.alerting.AlertIntent.SystemRoute("managed-alert-events",managedBinding,1) : null;
                var target = cloud.cloud() ? new io.tapstate.core.alerting.AlertIntent.SdkTarget(managedBinding,scope.clusterId(),managedBinding) : null;
                boolean outbound=AlertChannels.outboundEnabled(owner.parent.getEnvironment().getProperty("tapstate.alerting.outbound-enabled"));
                var host = new io.tapstate.spi.store.AlertStore.Host(scope,setup,deployment,active,route,target,signals::resourceEvidence,AlertChannels.capabilities(deployment,cloud,outbound));
                var store = owner.configuration.alertsForBoundRuntime(host, catalog, clock);
                var environment=owner.parent.getEnvironment();
                var links=cloud.cloud()?AlertMailLinks.none():new AlertMailLinks(environment.getProperty("tapstate.alerting.web-base-url"),
                        environment.getProperty("tapstate.browser-auth.public-origins"),Boolean.parseBoolean(environment.getProperty("tapstate.browser-auth.allow-insecure-loopback","false")));
                var planner = new AlertNotificationPlanner(store,clock,evaluatorId+":planning",cloud.cloud()?cloud.baseUrl():null,active,links);
                var maintenance=new AlertMaintenanceRuntime(store.maintenance().orElseThrow(),clock,active);maintenance.reporting(export);
                var planningRuntime = new AlertPlanningRuntime(planner);
                var deliveryRuntime = new AlertDeliveryRuntime(store,clock,evaluatorId+":delivery",active,new AlertChannels(deployment,cloud,clock,active,cloud.cloud()?scope.authorityId():null,outbound),
                        owner.root.authentication()::continueAlertTest);
                planner.onWorkCommitted(planningRuntime::wake, deliveryRuntime::wake);
                return new PipelineAlertRuntime.Services(store, new AlertEvaluationHost(store, catalog, deployment, clock, evaluatorId, active,retention).withPlanner(planner),catalog,planningRuntime,
                        deliveryRuntime,types.providers(),types.descriptions(),maintenance);
            }, owner.configuration.intents(), ownership::evaluationProof, active, clock,
                    diagnostics);
            runtime.validationFacts(validationFacts,completion->owner.configuration.releaseValidationSuccessHandoff(
                    owner.original.cache(),owner.original.preparation().businessScope(),completion,active),cloud.baseUrl());
            owner.alertRuntime.set(runtime);
            return runtime;
        }
        @Bean io.tapstate.control.core.AlertControlDispatcher alertControlDispatcher(NativeBusinessContext owner,
                PipelineAlertRuntime runtime, CloudRuntimeSettings cloud, Clock clock, AuditGate audit) {
            return new io.tapstate.control.core.AlertControlDispatcher() {
                @Override public Map<String, Object> dispatch(String operation, io.tapstate.control.core.CredentialAuthentication caller, Map<String, Object> input) {
                    return dispatch(operation, caller, input, java.util.Locale.ENGLISH);
                }
                @Override public Map<String, Object> dispatch(String operation, io.tapstate.control.core.CredentialAuthentication caller, Map<String, Object> input, java.util.Locale locale) {
                    owner.original.requireBusiness();
                    var setup = owner.original.binding().setup();
                    var scope=alertScope(owner,cloud);
                    var deployment = cloud.cloud() ? io.tapstate.core.alerting.AlertChannelPolicy.Deployment.CLOUD_MANAGED
                            : io.tapstate.core.alerting.AlertChannelPolicy.Deployment.ON_PREM;
                    return new AlertManagement(runtime::managementServices, originalCaller -> {
                        originalCaller.requireActive().run();
                        if (!owner.active.get() || originalCaller.storageScope().filter(owner.original.preparation().authScope()::equals).isEmpty())
                            throw ThreeLayerStorePort.refused();
                        if (!cloud.cloud()) return owner.root.authentication().alertAccess(originalCaller, setup);
                        return CloudAlertAccess.bind(originalCaller, scope, owner.original.preparation().authScope(), () -> {
                            owner.original.requireBusiness(); if (!owner.active.get()) throw ThreeLayerStorePort.refused();
                        });
                    }, runtime::health, scope, deployment, clock, audit, () -> {
                        var monitor = owner.cacheRttMonitor.get();
                        return monitor == null ? Map.of("source", "BACKGROUND", "status", "DISABLED") : monitor.diagnostics();
                    }).dispatch(operation, caller, input, locale);
                }
            };
        }
        @Bean(destroyMethod = "close") ProcessObservationWriter processObservationWriter(NativeBusinessContext owner, Engine engine,
                @org.springframework.beans.factory.annotation.Value("${tapstate.converge.interval-ms:1000}") String interval) {
            return new ProcessObservationWriter(owner.original.cache(),
                    org.springframework.boot.convert.DurationStyle.detectAndParse(interval, java.time.temporal.ChronoUnit.MILLIS), engine);
        }
        @Bean(destroyMethod = "close") PeriodicObservations periodicObservations() {
            return new PeriodicObservations();
        }

        @Bean(destroyMethod = "close") PipelineConvergences pipelineConvergences() {
            return new PipelineConvergences();
        }

        @Bean(destroyMethod = "close") ConvergenceDriver convergenceDriver(NativeBusinessContext owner, PipelineConverger converger,
                ObservationPublisher observations, RateSampler samples, MetricsExport export, NodeSessionLease node,
                ClusterMembershipGate membership, PipelineActuationOwnership ownership, EngineLifecycleActuator actuator,
                HazelcastInstance member, HazelcastExecutionPlans plans, RebuildAdmission admission, Clock clock, ClusterProperties cluster, HazelcastProperties hz,
                ConnectorProvisioner connectors, Engine engine, PipelineCaptureCoordinator captures, PipelineAlertRuntime alerts,
                ScopedSinkStateProvider resourceAlerts, ProcessObservationWriter observationWrites, PeriodicObservations periodicObservations,
                PipelineConvergences pipelineConvergences, CloudRuntimeSettings cloud, PipelineConnectorExecutions connectorExecutions,
                NativePipelineRunProgressPublisher runProgress, io.tapstate.core.logging.SecretRedactor redactor) {
            var operators = new HazelcastOperatorReadiness(member, Duration.ofSeconds(60));
            HazelcastOperatorReadiness.bindTerminalRead(member,
                    original -> !actuator.hasPendingSubmission(original.pipelineId()), owner.memberStorage::requireNode);
            var nativeRecheck = new NativeStoppedTerminalRecheck(owner.configuration, owner.original.cache(), engine,
                    plans, operators, owner.memberStorage::requireNode);
            StoppedTerminalRecheck stopped = stoppedTerminalRecheck(cluster, hz, member, membership, nativeRecheck);
            var scope = owner.original.preparation().businessScope();
            var changes = owner.configuration.rebuilds();
            if (!(captures instanceof ScopedPipelineCaptureCoordinator scopedCaptures)) throw ThreeLayerStorePort.refused();
            var rebuilds = new PipelineRebuildCoordinator(new PipelineRebuildCoordinator.Stores(owner.port.artifacts(), owner.port.schemas(),
                    owner.original.cache(), owner.context.getBean(SrsStores.class).consumers(), changes,
                    owner.original.cache().pipelineRebuilds(scope, owner.memberStorage::requireNode), owner.configuration.keyMoveWindows()),
                    new PipelinePrivateNoteRetirement(owner.configuration.requiredNotes(), changes, connectors),
                    () -> node.currentFence().orElseThrow(ThreeLayerStorePort::refused), owner.memberStorage::requireNode,
                    (request, manifest) -> verifyRetirementIdle(owner.memberStorage::requireNode, engine, scopedCaptures, request, manifest),
                    cluster.getWorkloadClaimTtl(), clock);
            var ports = new ScopedEngineLifecycleActuator.Ports(operators::prepare, operators::releaseHot,
                    rebuilds::rebuild, (original, command) -> plans.forRun(original, () -> {
                        owner.memberStorage.requireNode(); if (!ownership.proveClaim(original.scope(), command)) throw ThreeLayerStorePort.refused();
                    }), original -> localCapturePreparationLease(cloud.cloud(), cluster.getProfile(), hz.getDiscovery().getMode(), owner.original.binding().mode(),
                            member, membership, ownership, original), connectorExecutions,
                    cluster.getProfile() == ClusterProperties.Profile.SINGLE ? null : owner.original.cache().clusterCapacity(scope),
                    admission instanceof DurableClusterRebuildAdmission durable ? durable : null,
                    previous -> ClusterMembershipController.sameCohort(member, membership, previous), operators::closeOriginalCapture);
            var observationSampling = new NativeObservationSampling(owner.configuration, owner.original.cache(), scopedCaptures,
                    pipeline -> engine.captureRun(pipeline).map(run -> {
                        ConvergenceDriver.checkInterruptedPeriodicReading();
                        if (!(run.operatorManifest().executionIdentity() instanceof ExecutionFence original)) throw ThreeLayerStorePort.refused();
                        return original;
                    }), pipeline -> plans.current(List.of(pipeline)).get(pipeline), owner.original.binding().defaultSourceId(), clock);
            return ConvergenceDriver.scoped(converger, observations, samples, export,
                    () -> owner.active.get() && node.active() && (cluster.getProfile() == ClusterProperties.Profile.SINGLE || membership.businessEligible()),
                    ownership, new ConvergenceDriver.ScopedPorts(owner.configuration.intents(), owner.original.cache(),
                            owner.memberStorage::requireNode, pass -> actuator.forPass(pass, ports, runProgress), pass -> {
                                return admission instanceof DurableClusterRebuildAdmission durable ? durable.forPass(pass) : admission;
                            }, admission::retain,
                            alerts, owner.context.getBean(PipelineFirstStatePreparer.class)::prepareDeferred,
                            pipelineId -> owner.configuration.intents().load(pipelineId)
                                    .filter(intent -> !intent.deleted() && PipelineRebuildCoordinator.clearsPrivateCapture(intent.desired()))
                                    .ifPresent(intent -> {
                                        org.slf4j.MDC.put(io.tapstate.core.logging.PipelineAttribution.STATE_GENERATION_MDC_KEY,
                                                Long.toString(intent.scope().stateGeneration()));
                                        // The rebuild store verifies the frozen claim and checkpoint.
                                        // Taking a fresh actuation claim here could invalidate them after restart.
                                        try (var ignored = ownership.enterPass(intent.scope())) {
                                            rebuilds.resume(intent.scope(), engine.captureRun(pipelineId).map(Engine.Run::operatorManifest));
                                        }
                                    }), observationSampling, observationWrites, stopped), periodicObservations, pipelineConvergences)
                    .withRunProgress(runProgress).withFailureRedactor(redactor)
                    .withStartAdmissionCheck(intent -> owner.context
                            .getBean(io.tapstate.control.core.PipelineStartService.class)
                            .acceptedCdcRefusal(StoredArtifacts.requirePipeline(owner.port.artifacts(), intent.scope().pipelineId()), intent))
                    .withDurableStopCompletion(owner.configuration.durableStopCompletionEnabled())
                    .withSettledStopCheck(settledStopIdleCheck(engine, actuator, scopedCaptures, plans));
        }

        static StoppedTerminalRecheck stoppedTerminalRecheck(ClusterProperties cluster, HazelcastProperties hz,
                HazelcastInstance member, ClusterMembershipGate membership, StoppedTerminalRecheck nativeRecheck) {
            // Completion receipts belong to this process. A peer may still own asynchronous reporting.
            if (cluster.getProfile() != ClusterProperties.Profile.SINGLE
                    || hz.getDiscovery().getMode() != HazelcastProperties.DiscoveryMode.NONE) return null;
            return (intent, checkpoint, original, tenure) -> {
                if (!NativeStoppedTerminalRecheck.localEvidence(member, membership, original)
                        || !nativeRecheck.unchanged(intent, checkpoint, original, tenure)) return false;
                return NativeStoppedTerminalRecheck.localEvidence(member, membership, original);
            };
        }

        static void verifyRetirementIdle(Runnable requireNode, Engine engine,
                ScopedPipelineCaptureCoordinator scopedCaptures, io.tapstate.spi.store.PipelineRebuildRequest request,
                Optional<io.tapstate.runtime.engine.OperatorRunManifest> manifest) {
            requireNode.run();
            var job = engine.captureRun(request.originalScope().pipelineId());
            if (job.isPresent() && (job.orElseThrow().isCarryingAJob()
                    || manifest.isEmpty() || !job.orElseThrow().operatorManifest().equals(manifest.orElseThrow()))) {
                throw ThreeLayerStorePort.refused();
            }
            if (manifest.isPresent() && manifest.orElseThrow().executionIdentity() instanceof ExecutionFence original
                    && scopedCaptures.hasCaptureForRetirement(request.originalScope(), request.originalClaim(), original)) {
                throw ThreeLayerStorePort.refused();
            }
        }

        static java.util.function.Predicate<PipelineIntentScope> settledStopIdleCheck(Engine engine,
                EngineLifecycleActuator actuator, ScopedPipelineCaptureCoordinator scopedCaptures,
                HazelcastExecutionPlans plans) {
            return intentScope -> {
                var pipelineId = intentScope.pipelineId();
                return !engine.isLost()
                        && !actuator.hasPendingSubmission(pipelineId)
                        && engine.captureRun(pipelineId).map(run -> run.status().isTerminal()).orElse(true)
                        && !scopedCaptures.hasPipelineWork(pipelineId)
                        && !scopedCaptures.hasScope(intentScope)
                        && plans.noLivePlan(intentScope);
            };
        }
        @Bean(destroyMethod = "close") PipelineStatusDiagnostics nativePipelineStatusDiagnostics(NativeBusinessContext owner, Engine engine,
                PipelineActuationOwnership ownership, HazelcastExecutionPlans plans, HazelcastInstance member) {
            return new NativePipelineStatusDiagnostics(owner.original.preparation().businessScope(),
                    owner.configuration.intents(), owner.configuration.preparations(), engine, ownership, owner.active::get,
                    owner.original.cache()::pipelineStates,
                    new NativePipelineLifecycleState(engine, plans, ExecutionAuthorization.of(member)::observedAuthorization, owner.active::get));
        }
        @Bean io.tapstate.control.core.PipelineRunProgressQuery nativePipelineRunProgressQuery(NativeBusinessContext owner) {
            return new NativePipelineRunProgressQuery(owner.original.preparation().businessScope(),
                    owner.configuration.intents(), owner.configuration.preparations(), owner.active::get, owner.original.cache());
        }
        @Bean(destroyMethod = "close") NativePipelineRunProgressPublisher pipelineRunProgressPublisher(
                NativeBusinessContext owner, HazelcastInstance member, Engine engine, RebuildAdmission rebuilds) {
            var sender = owner.parent.getBeanProvider(CloudProductOutcomes.class).getIfAvailable();
            return new NativePipelineRunProgressPublisher(owner.original.cache(), owner.original.preparation().businessScope(),
                    owner.configuration.intents(), owner.memberStorage::requireNode, member, engine)
                    .withOutcomes(sender == null ? null : sender.pipelineReceipts())
                    .withRecovery(rebuilds instanceof DurableClusterRebuildAdmission durable ? durable : null);
        }
        @Bean(initMethod = "start", destroyMethod = "")
        RetiredPipelinePayloadCleanup retiredPipelinePayloadCleanup(NativeBusinessContext owner, NodeSessionLease node) {
            var scope = owner.original.preparation().businessScope();
            if (owner.payloadCleanup != null) throw new IllegalStateException("retired payload cleanup already owned");
            owner.payloadCleanup = new RetiredPipelinePayloadCleanup(guard -> owner.original.cache().retiredPipelinePayloads(scope, () -> {
                guard.run(); owner.memberStorage.requireNode();
            }), owner.configuration.keyMoveWindows(), node::currentFence, () -> owner.active.get() && node.active());
            return owner.payloadCleanup;
        }
        @Bean RequestMappingHandlerMapping runtimeRequestMappingHandlerMapping() {
            var mapping = new OperationRequestMappingHandlerMapping(); mapping.setOrder(0);
            mapping.setPathPrefixes(Map.of("/api", HandlerTypePredicate.forAnnotation(org.springframework.web.bind.annotation.RestController.class)));
            return mapping;
        }
    }
}
