package io.tapstate.e2e;

import io.tapstate.app.Bootstrap;
import io.tapstate.app.IsolatedConnectionDiagnostics;
import io.tapstate.app.ObservationWorkerFixture;
import io.tapstate.control.core.ArtifactMutationService;
import io.tapstate.core.lifecycle.RateSample;
import io.tapstate.runtime.engine.nest.NestOutputReplay;
import io.tapstate.runtime.scheduler.LifecycleActuator;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.spi.store.OperatorPlacement;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelineIntentSnapshot;
import io.tapstate.spi.store.PipelineIntentStore;
import io.tapstate.spi.store.WorkloadClaim;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.testsupport.MongoRenewedTopology;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.boot.web.server.context.WebServerInitializedEvent;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.ApplicationListener;
import org.springframework.context.event.ContextRefreshedEvent;
import org.springframework.core.env.MapPropertySource;
import org.springframework.scheduling.config.ScheduledTask;
import org.springframework.scheduling.config.ScheduledTaskHolder;
import org.springframework.web.util.UriComponentsBuilder;

import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * The product booted inside the test JVM, from its real assembly root.
 *
 * <p>This is the fast tier, and the store is still real: the control plane's audit gate is built
 * from a live store connection, so a specification cannot be served by an in-memory stand-in without
 * ceasing to exercise the write verbs it is there to check. Speed comes from skipping the process
 * launch, not from skipping the product.
 */
final class InProcessServer implements ServerHandle {

    /**
     * The scheduled pass that republishes every pipeline's observation, as the scheduler renders it:
     * a scheduled method's string form is its declaring class and method name.
     */
    private static final String PUBLISHING_PASS = "io.tapstate.app.ConvergenceDriver.schedule";

    private final ConfigurableApplicationContext context;
    private final URI baseUrl;
    private final Path stagingDirectory;
    private final boolean ownsStagingDirectory;
    private final List<ConfigurableApplicationContext> refreshedContexts;

    private InProcessServer(ConfigurableApplicationContext context, URI baseUrl, Path stagingDirectory, boolean ownsStagingDirectory,
            List<ConfigurableApplicationContext> refreshedContexts) {
        this.context = context;
        this.refreshedContexts = refreshedContexts;
        this.baseUrl = baseUrl;
        this.stagingDirectory = stagingDirectory;
        this.ownsStagingDirectory = ownsStagingDirectory;
    }

    private Object nativeBusiness() throws ReflectiveOperationException {
        Class<?> rootType = Class.forName("io.tapstate.app.StorageRoot");
        var root = context.getBean(rootType);
        var runtimeMethod = rootType.getDeclaredMethod("runtime");
        runtimeMethod.setAccessible(true);
        var runtime = runtimeMethod.invoke(root);
        var businessMethod = runtime.getClass().getDeclaredMethod("business");
        businessMethod.setAccessible(true);
        return ((java.util.Optional<?>) businessMethod.invoke(runtime)).orElseThrow();
    }

    @SuppressWarnings("unchecked")
    Map<OperatorPlacement, Long> inspectStoppedNest(
            PipelineIntentSnapshot intent, long epoch,
            BiConsumer<String, NestOutputReplay> visitor) throws ReflectiveOperationException {
        var business = nativeBusiness();
        var method = business.getClass().getDeclaredMethod("inspectStoppedNest",
                PipelineIntentSnapshot.class, long.class,
                BiConsumer.class);
        method.setAccessible(true);
        return (Map<OperatorPlacement, Long>)
                org.springframework.util.ReflectionUtils.invokeMethod(method, business, intent, epoch, visitor);
    }

    @SuppressWarnings("unchecked")
    List<io.tapstate.spi.store.SinkPreparationStore.Input> stoppedSyncPreparations(PipelineIntentSnapshot intent,
            long epoch, io.tapstate.core.model.PipelineResource candidate) throws ReflectiveOperationException {
        var business = nativeBusiness();
        var method = business.getClass().getDeclaredMethod("stoppedSyncPreparations",
                PipelineIntentSnapshot.class, long.class, io.tapstate.core.model.PipelineResource.class);
        method.setAccessible(true);
        return (List<io.tapstate.spi.store.SinkPreparationStore.Input>) org.springframework.util.ReflectionUtils
                .invokeMethod(method, business, intent, epoch, candidate);
    }

    @SuppressWarnings("unchecked")
    Map<String, Long> compareStoppedSyncRows(PipelineIntentSnapshot intent,
            long epoch, io.tapstate.core.model.PipelineResource candidate) throws ReflectiveOperationException {
        var business = nativeBusiness();
        var method = business.getClass().getDeclaredMethod("compareStoppedSyncRows",
                PipelineIntentSnapshot.class, long.class, io.tapstate.core.model.PipelineResource.class);
        method.setAccessible(true);
        return (Map<String, Long>) org.springframework.util.ReflectionUtils
                .invokeMethod(method, business, intent, epoch, candidate);
    }

    String prepareStoppedNestRows(PipelineIntentSnapshot intent, long epoch,
            io.tapstate.core.model.PipelineResource candidate, java.util.function.BiConsumer<String, byte[]> staging)
            throws ReflectiveOperationException {
        var business = nativeBusiness();
        var method = business.getClass().getDeclaredMethod("prepareStoppedNestRows",
                PipelineIntentSnapshot.class, long.class, io.tapstate.core.model.PipelineResource.class,
                java.util.function.BiConsumer.class);
        method.setAccessible(true);
        return (String) org.springframework.util.ReflectionUtils.invokeMethod(method, business, intent, epoch, candidate, staging);
    }

    String verifyStoppedNestRows(PipelineIntentSnapshot intent, long epoch,
            io.tapstate.core.model.PipelineResource candidate) throws ReflectiveOperationException {
        var business = nativeBusiness();
        var method = business.getClass().getDeclaredMethod("verifyStoppedNestRows",
                PipelineIntentSnapshot.class, long.class, io.tapstate.core.model.PipelineResource.class);
        method.setAccessible(true);
        return (String) org.springframework.util.ReflectionUtils.invokeMethod(method, business, intent, epoch, candidate);
    }

    /** Boots the assembly against the given store and returns once its surface is listening. */
    static InProcessServer start(String storeUri) {
        return start(storeUri, SharedMongo.OPERATOR_STATE_DATABASE);
    }

    static InProcessServer startPrepared(PreparedNativeStore storage) {
        return startPrepared(storage, List.of());
    }

    static InProcessServer startPrepared(PreparedNativeStore storage, List<String> additionalArguments) {
        return startPrepared(storage, additionalArguments, null);
    }
    static InProcessServer startPrepared(PreparedNativeStore storage, List<String> additionalArguments,
            io.tapstate.control.core.AiProviderClient provider) {
        return startPrepared(storage, additionalArguments, provider, null);
    }

    static InProcessServer startWithConnectionDiagnostics(PreparedNativeStore storage) {
        return startPrepared(storage, List.of(), null, new IsolatedConnectionDiagnostics(storage.clusterId(), storage.cacheDatabase()));
    }

    private static InProcessServer startPrepared(PreparedNativeStore storage, List<String> additionalArguments,
            io.tapstate.control.core.AiProviderClient provider, IsolatedConnectionDiagnostics diagnostics) {
        return startPrepared(storage, additionalArguments, provider, diagnostics, null);
    }

    static InProcessServer startPreparedBeforeSharedReader(PreparedNativeStore storage, List<String> arguments,
            Consumer<io.tapstate.spi.capture.CaptureConfig> beforeReader) {
        return startPrepared(storage, arguments, null, null, beforeReader);
    }

    private static InProcessServer startPrepared(PreparedNativeStore storage, List<String> additionalArguments,
            io.tapstate.control.core.AiProviderClient provider, IsolatedConnectionDiagnostics diagnostics,
            Consumer<io.tapstate.spi.capture.CaptureConfig> beforeReader) {
        var arguments = new java.util.ArrayList<String>();
        for (String value : List.of("--tapstate.cluster.id=" + storage.clusterId(),
                "--tapstate.hz.member-port=0", "--tapstate.hz.jet.cooperative-thread-count=2")) {
            String key = value.substring(0, value.indexOf('=') + 1);
            if (additionalArguments.stream().noneMatch(argument -> argument.startsWith(key))) arguments.add(value);
        }
        arguments.addAll(additionalArguments);
        return start(storage.configurationUri(), null, arguments, provider, diagnostics, storage.connectorDirectory(), beforeReader);
    }

    /** Boots the assembly with an explicit operator-state database. */
    static InProcessServer start(String storeUri, String operatorStateDatabase) {
        return start(storeUri, operatorStateDatabase, List.of());
    }

    /** Additional settings let a focused witness select the actual Cloud assembly. */
    static InProcessServer start(String storeUri, String operatorStateDatabase, List<String> additionalArguments) {
        return start(storeUri, operatorStateDatabase, additionalArguments, null);
    }

    static InProcessServer start(String storeUri, String operatorStateDatabase, List<String> additionalArguments,
            io.tapstate.control.core.AiProviderClient provider) {
        return start(storeUri, operatorStateDatabase, additionalArguments, provider, null, null, null);
    }

    private static InProcessServer start(String storeUri, String operatorStateDatabase, List<String> additionalArguments,
            io.tapstate.control.core.AiProviderClient provider, IsolatedConnectionDiagnostics diagnostics, Path retainedDirectory,
            Consumer<io.tapstate.spi.capture.CaptureConfig> beforeReader) {
        boolean ownsStagingDirectory = retainedDirectory == null;
        Path stagingDirectory = ownsStagingDirectory ? ServerHandle.privateStagingDirectory() : retainedDirectory;
        ConfigurableApplicationContext context;
        var refreshed = new java.util.concurrent.CopyOnWriteArrayList<ConfigurableApplicationContext>();
        try {
            context = boot(storeUri, operatorStateDatabase, stagingDirectory, additionalArguments, refreshed, provider, diagnostics, beforeReader);
        } catch (RuntimeException e) {
            // Nothing is handed back to close, so nothing else will ever clear this up. Attached rather
            // than thrown: why the assembly did not boot is the thing a reader needs.
            try {
                if (ownsStagingDirectory) ServerHandle.discardStagingDirectory(stagingDirectory);
            } catch (RuntimeException cleanup) {
                e.addSuppressed(cleanup);
            }
            throw e;
        }
        int port = ((WebServerApplicationContext) context).getWebServer().getPort();
        String address = context.getEnvironment().getProperty("server.address", "127.0.0.1");
        URI endpoint = UriComponentsBuilder.newInstance().scheme("http").host(address).port(port).build().toUri();
        return new InProcessServer(context, endpoint, stagingDirectory, ownsStagingDirectory, refreshed);
    }

    private static ConfigurableApplicationContext boot(String storeUri, String operatorStateDatabase,
            Path stagingDirectory, List<String> additionalArguments,
            java.util.concurrent.CopyOnWriteArrayList<ConfigurableApplicationContext> refreshedContexts,
            io.tapstate.control.core.AiProviderClient provider, IsolatedConnectionDiagnostics diagnostics,
            Consumer<io.tapstate.spi.capture.CaptureConfig> beforeReader) {
        var arguments = new java.util.ArrayList<>(additionalArguments);
        if (arguments.stream().noneMatch(value -> value.startsWith("--server.address="))) {
            arguments.add("--server.address=127.0.0.1");
        }
        if (arguments.stream().noneMatch(value -> value.startsWith("--server.port="))) {
            arguments.add("--server.port=0");
        }
        var defaults = new java.util.ArrayList<>(List.of(
                        "tapstate.store.mongo.enabled=true",
                        "tapstate.store.mongo.uri=" + storeUri,
                        // The container speaks plaintext; store TLS is opt-in, so no flag is needed.
                        "tapstate.store.mongo.server-selection-timeout=5s",
                        // This tier's working directory is the harness's own module, and the setting's
                        // default is relative to it.
                        ServerHandle.PLUGINS_DIRECTORY_SETTING + "=" + stagingDirectory,
                        ServerHandle.ALSO_ACCEPT_IDS_SETTING + "=" + E2eConnectorJar.CONNECTOR_ID));
        if (operatorStateDatabase != null) defaults.add(ServerHandle.OPERATOR_STATE_DATABASE_SETTING + "=" + operatorStateDatabase);
        var builder = new SpringApplicationBuilder(Bootstrap.class);
        if (beforeReader != null) {
            builder.initializers(context -> context.getBeanFactory().registerSingleton("sharedCdcBeforeReader", beforeReader));
        }
        String advertiseSetting = "--" + MongoRenewedTopology.CONTROL_ADVERTISE_URL + "=";
        if (arguments.stream().anyMatch(argument -> argument.startsWith(advertiseSetting) && argument.endsWith(":0"))) {
            builder.listeners((ApplicationListener<WebServerInitializedEvent>) event -> {
                var environment = ((ConfigurableApplicationContext) event.getApplicationContext()).getEnvironment();
                var url = MongoRenewedTopology.controlUrl(environment.getRequiredProperty("server.address"),
                        event.getWebServer().getPort());
                environment.getPropertySources().addFirst(new MapPropertySource("fixtureControlEndpoint",
                        Map.of(MongoRenewedTopology.CONTROL_ADVERTISE_URL, url.toString())));
            });
        }
        if (diagnostics != null) {
            builder.initializers(context -> context.getBeanFactory().registerSingleton("isolatedConnectionDiagnostics", diagnostics));
        }
        if (provider != null) {
            builder.initializers(context -> context.addBeanFactoryPostProcessor(factory -> {
                var registry = (org.springframework.beans.factory.support.BeanDefinitionRegistry) factory;
                if (registry.containsBeanDefinition("aiProviderClient")) registry.removeBeanDefinition("aiProviderClient");
                var definition = new org.springframework.beans.factory.support.RootBeanDefinition(
                        io.tapstate.control.core.AiProviderClient.class, () -> provider);
                definition.setPrimary(true);
                if (provider instanceof AutoCloseable) definition.setDestroyMethodName("close");
                registry.registerBeanDefinition("aiProviderClient", definition);
            }));
        }
        return builder
                .listeners((ApplicationListener<ContextRefreshedEvent>) event -> {
                    if (event.getApplicationContext() instanceof ConfigurableApplicationContext refreshed)
                        refreshedContexts.addIfAbsent(refreshed);
                })
                .properties(defaults.toArray(String[]::new))
                // Port zero, then read back what was granted: a hard-coded port turns a busy machine
                // into a flaky suite. Both are command-line arguments rather than default properties
                // because the product's application configuration publishes 8080 as its default, and a
                // default property is the lowest-ranked source Spring has.
                //
                // The address is half of it. A free port alone binds the wildcard, and a wildcard bind
                // does not reserve 127.0.0.1:<port>: the allocator hands one out even when another local
                // process already holds that port on the loopback alone, and a connection to the loopback
                // is then routed to that more specific holder. The server would come up, report the port
                // it was granted, and receive none of the requests -- every route answering whatever bare
                // status the stranger returns. Binding the loopback makes the collision impossible,
                // because the allocator will not hand out a loopback port that is already taken.
                .run(arguments.toArray(String[]::new));
    }

    @Override
    public URI baseUrl() {
        return baseUrl;
    }

    Object nativeLifecycleActuator() {
        return refreshedContexts.stream()
                .filter(owner -> owner.isActive() && belongsToThisServer(owner)
                        && owner.getBeanFactory().containsLocalBean("lifecycleActuator"))
                .findFirst().orElseThrow().getBean("lifecycleActuator");
    }

    boolean hasLocalCapture(String pipeline) throws ReflectiveOperationException {
        var captures = field(nativeLifecycleActuator(), "captureCoordinator");
        var hasWork = captures.getClass().getDeclaredMethod("hasPipelineWork", String.class);
        hasWork.setAccessible(true);
        return (boolean) hasWork.invoke(captures, pipeline);
    }

    URI advertisedControlUrl() throws ReflectiveOperationException {
        var engine = field(nativeLifecycleActuator(), "engine");
        var member = (com.hazelcast.core.HazelcastInstance) field(engine, "member");
        return URI.create(member.getCluster().getLocalMember().getAttribute("tapstate.control-url"));
    }

    void withOriginalCaptureClosing(String pipeline, boolean expireJetResult, Runnable requestStop, Runnable whileClosing)
            throws Exception {
        var actuator = nativeLifecycleActuator();
        var engine = (io.tapstate.runtime.engine.Engine) field(actuator, "engine");
        var run = engine.captureRun(pipeline).orElseThrow();
        var original = run.operatorManifest().executionIdentity();
        if (expireJetResult) forgetJetResult(pipeline, engine, run);
        var scopeMethod = original.getClass().getDeclaredMethod("scope");
        scopeMethod.setAccessible(true);
        var scope = (PipelineIntentScope) scopeMethod.invoke(original);
        var captures = field(actuator, "captureCoordinator");
        var receipts = field(field(captures, "stores"), "boundedLoads");
        var retire = captures.getClass().getDeclaredMethod("retireExact", original.getClass(), WorkloadClaimFence.class);
        retire.setAccessible(true);
        var ownership = field(actuator, "actuation");
        var control = ownership.getClass().getDeclaredMethod("control", PipelineIntentScope.class);
        control.setAccessible(true);
        try (var held = (AutoCloseable) control.invoke(ownership, scope);
                var worker = java.util.concurrent.Executors.newSingleThreadExecutor()) {
            var claim = held.getClass().getDeclaredMethod("claim");
            claim.setAccessible(true);
            var fence = (WorkloadClaimFence) claim.invoke(held);
            var endTenure = held.getClass().getDeclaredMethod("endTenure");
            endTenure.setAccessible(true);
            var started = new java.util.concurrent.CompletableFuture<Thread>();
            var close = new java.util.concurrent.FutureTask<Void>(() -> {
                started.complete(Thread.currentThread());
                retire.invoke(captures, original, fence);
                return null;
            });
            try {
                // Retirement marks the session as stopping before taking the receipt monitor to close its IO.
                synchronized (receipts) {
                    worker.execute(close);
                    var thread = started.get(5, java.util.concurrent.TimeUnit.SECONDS);
                    var threads = java.lang.management.ManagementFactory.getThreadMXBean();
                    Await.until("the original capture to enter retirement before closing its IO",
                            java.time.Duration.ofSeconds(10), () -> {
                                var info = threads.getThreadInfo(thread.threadId());
                                return info != null && info.getLockInfo() != null
                                        && info.getLockInfo().getIdentityHashCode() == System.identityHashCode(receipts);
                            }, () -> "original retirement thread=" + threads.getThreadInfo(thread.threadId()));
                    requestStop.run();
                    endTenure.invoke(held);
                    whileClosing.run();
                }
                close.get(15, java.util.concurrent.TimeUnit.SECONDS);
            } finally {
                close.cancel(true);
            }
        }
    }

    void endJetRunAndClaim(String pipeline) throws Exception {
        awaitPublishingIdle(convergenceDriver());
        var actuator = nativeLifecycleActuator();
        var engine = (io.tapstate.runtime.engine.Engine) field(actuator, "engine");
        var run = engine.captureRun(pipeline).orElseThrow();
        var execution = run.operatorManifest().executionIdentity();
        var scopeAccessor = execution.getClass().getDeclaredMethod("scope");
        scopeAccessor.setAccessible(true);
        var scope = (io.tapstate.spi.store.PipelineIntentScope) scopeAccessor.invoke(execution);

        forgetJetResult(pipeline, engine, run);

        endClaim(field(actuator, "actuation"), scope);
    }

    private static void endClaim(Object ownership, PipelineIntentScope scope) throws Exception {
        var control = ownership.getClass().getDeclaredMethod("control", io.tapstate.spi.store.PipelineIntentScope.class);
        control.setAccessible(true);
        try (var held = (AutoCloseable) control.invoke(ownership, scope)) {
            var endTenure = held.getClass().getDeclaredMethod("endTenure");
            endTenure.setAccessible(true);
            endTenure.invoke(held);
        }
    }

    private static void forgetJetResult(String pipeline, io.tapstate.runtime.engine.Engine engine,
            io.tapstate.runtime.engine.Engine.Run run) throws Exception {
        run.cancel();
        if (!run.awaitTerminal(java.time.Duration.ofSeconds(30))) throw new AssertionError("Jet job did not end");
        var member = (com.hazelcast.core.HazelcastInstance) field(engine, "member");
        // Simulate expiry of the terminal Jet result without letting convergence close the local capture.
        member.getMap(com.hazelcast.jet.impl.JobRepository.JOB_RESULTS_MAP_NAME).delete(run.jobId());
        if (engine.captureRun(pipeline).isPresent()) throw new AssertionError("Jet still has a handle for " + pipeline);
    }

    /**
     * Stops this server publishing observations, while leaving everything that answers a read alone.
     *
     * <p>The situation a reader has to be able to tell apart from a healthy run is one where the thing
     * that keeps observations current has stopped and the surface serving them has not. Nothing in the
     * product separates those two: there is one supported role and it runs both, and the store backs
     * both, so making the store unreachable takes the read face down with the publisher and leaves
     * nothing to read. Cancelling the scheduled task is the only way to produce the situation without
     * inventing a switch in the product for a test to flip.
     *
     * <p>In this tier only, and deliberately so -- it reaches inside the running application, which is
     * exactly what the tier boundary exists to keep out of {@link ServerHandle}. A case that needs this
     * is a case about the server's internals, and it names this tier rather than pretending to be
     * portable.
     *
     * <p>The pass is matched by name because it is not visible from here, and the count returned is what
     * makes that safe: rename or move it and this cancels nothing, so a caller that insists on exactly one
     * gets a red rather than a case that keeps passing while measuring a publisher which never stopped.
     * Without that insistence the two are the same green -- measured, not imagined: the first version of
     * this matched on the runnable's type, the scheduler wraps it, and the cancel found nothing.
     *
     * @return how many scheduled tasks were cancelled; a caller must refuse anything but what it expects
     */
    private final java.util.List<Runnable> stoppedPublishers=new java.util.concurrent.CopyOnWriteArrayList<>();
    int publishObservationsOnce(){stoppedPublishers.forEach(Runnable::run);return stoppedPublishers.size();}
    int stopPublishingObservations() {
        int cancelled = 0;
        for (var owner : refreshedContexts) {
            if (!owner.isActive() || !belongsToThisServer(owner)) continue;
            for (ScheduledTaskHolder holder : owner.getBeansOfType(ScheduledTaskHolder.class).values()) {
                for (ScheduledTask task : holder.getScheduledTasks()) {
                    // The runnable is wrapped by the scheduler; its rendering names the scheduled method.
                    if (PUBLISHING_PASS.equals(String.valueOf(task.getTask().getRunnable()))) {
                        Runnable scheduled = task.getTask().getRunnable();
                        Object driver = owner.getBean("convergenceDriver");
                        stoppedPublishers.add(synchronousPublishingPass(driver));
                        task.cancel();
                        awaitPublishingIdle(driver);
                        cancelled++;
                    }
                }
            }
        }
        return cancelled;
    }

    /** Stops future dispatch and waits for in-flight writes before a test plants its own observation. */
    int stopPublishingObservationsAndAwaitWorkers() {
        int cancelled = stopPublishingObservations();
        ObservationWorkerFixture.stopAndAwait(refreshedContexts.stream()
                .filter(owner -> owner.isActive() && belongsToThisServer(owner)).toList());
        return cancelled;
    }

    void awaitObservationWorkersIdle() {
        ObservationWorkerFixture.awaitIdle(refreshedContexts.stream()
                .filter(owner -> owner.isActive() && belongsToThisServer(owner)).toList());
    }

    void rejectInitialLoadSample(PipelineIntentScope scope, WorkloadClaimFence claim, Runnable beforeRejection) {
        ObservationWorkerFixture.rejectInitialLoadSample(refreshedContexts.stream()
                .filter(owner -> owner.isActive() && belongsToThisServer(owner)).toList(), scope, claim, beforeRejection);
    }

    void offerInitialLoadSample(PipelineIntentScope scope, WorkloadClaimFence claim, RateSample sample) {
        ObservationWorkerFixture.offerInitialLoadSample(refreshedContexts.stream()
                .filter(owner -> owner.isActive() && belongsToThisServer(owner)).toList(), scope, claim, sample);
    }

    void awaitStopWorkerIdle(String pipeline) {
        ObservationWorkerFixture.awaitStopIdle(refreshedContexts.stream()
                .filter(owner -> owner.isActive() && belongsToThisServer(owner)).toList(), pipeline);
    }

    void awaitAlertScanReady() {
        ObservationWorkerFixture.awaitAlertScanReady(refreshedContexts.stream()
                .filter(owner -> owner.isActive() && belongsToThisServer(owner)).toList());
    }

    /** The real scheduled pass, for a case that controls its storage interleaving. */
    Runnable publishingObservations() {
        return synchronousPublishingPass(convergenceDriver());
    }

    void awaitConvergenceIdle() {
        awaitPublishingIdle(convergenceDriver());
    }

    private Object convergenceDriver() {
        var passes = new java.util.ArrayList<Object>();
        for (var owner : refreshedContexts) {
            if (!owner.isActive() || !belongsToThisServer(owner)) continue;
            for (ScheduledTaskHolder holder : owner.getBeansOfType(ScheduledTaskHolder.class).values()) {
                for (ScheduledTask task : holder.getScheduledTasks()) {
                    if (PUBLISHING_PASS.equals(String.valueOf(task.getTask().getRunnable())))
                        passes.add(owner.getBean("convergenceDriver"));
                }
            }
        }
        if (passes.size() != 1) throw new AssertionError("expected one native convergence pass: " + passes.size());
        return passes.getFirst();
    }

    /** Interleave the selected Pipeline's real work with a manually driven pass after scheduling stops. */
    AutoCloseable beforeCheckingJobPresence(String pipeline, Consumer<LifecycleActuator> before)
            throws ReflectiveOperationException {
        return beforeActuation(pipeline, "isCarryingAJob", before);
    }

    /** Interleave a definition write before the selected Pipeline's next start checks its revision. */
    AutoCloseable beforeStartingJob(String pipeline, Runnable before) throws ReflectiveOperationException {
        var armed = new java.util.concurrent.atomic.AtomicBoolean(true);
        return beforeActuation(pipeline, "start", ignored -> {
            if (armed.compareAndSet(true, false)) before.run();
        });
    }

    AutoCloseable beforeClosingForStop(String pipeline, Runnable before) throws ReflectiveOperationException {
        return beforeActuation(pipeline, "closeForStop", ignored -> before.run());
    }

    /** Fails only the worker's CONFIG release after it has committed the CACHE checkpoint. */
    AutoCloseable interruptStopBeforePermitRelease() throws ReflectiveOperationException {
        return replaceScopedPort("intents", original -> interruptedPermitRelease((PipelineIntentStore) original));
    }

    private static PipelineIntentStore interruptedPermitRelease(PipelineIntentStore original) {
        return (PipelineIntentStore) java.lang.reflect.Proxy.newProxyInstance(PipelineIntentStore.class.getClassLoader(),
                new Class<?>[]{PipelineIntentStore.class}, (proxy, method, args) -> {
                    if (method.getName().equals("releaseStopCompletion")) {
                        throw new IllegalStateException("Stop interrupted before releasing its completion permit");
                    }
                    try {
                        Object result = method.invoke(original, args);
                        return method.getName().equals("guardedBy")
                                ? interruptedPermitRelease((PipelineIntentStore) result) : result;
                    } catch (java.lang.reflect.InvocationTargetException failure) {
                        throw failure.getCause();
                    }
                });
    }

    @SuppressWarnings("unchecked")
    private AutoCloseable beforeActuation(String pipeline, String operation, Consumer<LifecycleActuator> before)
            throws ReflectiveOperationException {
        return replaceScopedPort("actuators", original ->
                observedActuators((Function<Object, LifecycleActuator>) original, pipeline, operation, before));
    }

    private AutoCloseable replaceScopedPort(String port, Function<Object, ?> replacement)
            throws ReflectiveOperationException {
        Object driver = convergenceDriver();
        awaitPublishingIdle(driver);
        var portsField = driver.getClass().getDeclaredField("scoped");
        portsField.setAccessible(true);
        Object original = portsField.get(driver);
        var components = original.getClass().getRecordComponents();
        var types = new Class<?>[components.length];
        var arguments = new Object[components.length];
        for (int index = 0; index < components.length; index++) {
            var component = components[index];
            types[index] = component.getType();
            var accessor = component.getAccessor();
            accessor.setAccessible(true);
            Object value = accessor.invoke(original);
            arguments[index] = port.equals(component.getName()) ? replacement.apply(value) : value;
        }
        var constructor = original.getClass().getDeclaredConstructor(types);
        constructor.setAccessible(true);
        portsField.set(driver, constructor.newInstance(arguments));
        return () -> { awaitPublishingIdle(driver); portsField.set(driver, original); };
    }

    private static Function<Object, LifecycleActuator> observedActuators(
            Function<Object, LifecycleActuator> original, String pipeline, String operation,
            Consumer<LifecycleActuator> before) {
        return pass -> {
            LifecycleActuator actuator = original.apply(pass);
            return (LifecycleActuator) java.lang.reflect.Proxy.newProxyInstance(LifecycleActuator.class.getClassLoader(),
                    new Class<?>[]{LifecycleActuator.class}, (proxy, method, args) -> {
                        if (operation.equals(method.getName()) && pipeline.equals(args[0])) before.accept(actuator);
                        try {
                            return method.invoke(actuator, args);
                        } catch (java.lang.reflect.InvocationTargetException e) {
                            throw e.getCause();
                        }
                    });
        };
    }

    /** The real publisher in this server's scheduled business context, for a scoped read barrier. */
    Object observationPublisher() {
        var publishers = new java.util.ArrayList<Object>();
        for (var owner : refreshedContexts) {
            if (!owner.isActive() || !belongsToThisServer(owner)) continue;
            for (ScheduledTaskHolder holder : owner.getBeansOfType(ScheduledTaskHolder.class).values())
                for (ScheduledTask task : holder.getScheduledTasks())
                    if (PUBLISHING_PASS.equals(String.valueOf(task.getTask().getRunnable())))
                        publishers.add(owner.getBean("observationPublisher"));
        }
        if (publishers.size() != 1) throw new AssertionError("expected one native publisher: " + publishers.size());
        return publishers.getFirst();
    }

    /** Delay only a real acquisition for this server. The delegate decides every claim and fence. */
    AutoCloseable aroundPipelineClaim(BiConsumer<PipelineIntentScope, Boolean> barrier)
            throws ReflectiveOperationException {
        var claims = field(field(convergenceDriver(), "actuation"), "claims");
        var store = claims.getClass().getDeclaredField("store");
        store.setAccessible(true);
        var type = io.tapstate.spi.store.DeadlineWorkloadClaimStore.class;
        var original = type.cast(store.get(claims));
        store.set(claims, java.lang.reflect.Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type},
                (proxy, method, args) -> {
                    var scope = (method.getName().equals("acquireNodeBackedPipeline")
                            || method.getName().equals("acquirePipeline")) ? (PipelineIntentScope) args[0] : null;
                    if (scope != null) barrier.accept(scope, false);
                    try {
                        var result = method.invoke(original, args);
                        if (scope != null) barrier.accept(scope, true);
                        return result;
                    } catch (java.lang.reflect.InvocationTargetException failed) {
                        throw failed.getCause();
                    }
                }));
        return () -> store.set(claims, original);
    }

    /** Hold this server's own local convergence slot until the command is queued or has failed. */
    <T> T duringLocalPass(io.tapstate.spi.store.PipelineIntentScope scope, java.util.concurrent.Callable<T> request)
            throws Exception {
        return duringLocalPass(scope, request, () -> {});
    }

    private <T> T duringLocalPass(PipelineIntentScope scope, java.util.concurrent.Callable<T> request, Runnable queued)
            throws Exception {
        var owner = field(convergenceDriver(), "actuation");
        var enter = owner.getClass().getDeclaredMethod("enterPass", scope.getClass());
        enter.setAccessible(true);
        var waiting = (java.util.Set<?>) field(owner, "waitingControls");
        var call = new java.util.concurrent.FutureTask<>(request);
        var worker = new Thread(call, "stopped-command");
        try {
            try (var pass = (AutoCloseable) enter.invoke(owner, scope)) {
                worker.start();
                Await.until("the stopped command to reach the held pass", java.time.Duration.ofSeconds(10),
                        () -> waiting.contains(scope.pipelineId()) || call.isDone(), () -> scope.pipelineId());
                if (!call.isDone()) queued.run();
            }
            return call.get(15, java.util.concurrent.TimeUnit.SECONDS);
        } finally {
            if (!call.isDone()) call.cancel(true);
            worker.join(5000);
        }
    }

    /** Pause the audited action on its request thread, preserving the original prepared command. */
    AutoCloseable beforeDeletionRuns(Runnable barrier) throws ReflectiveOperationException {
        var business = (ConfigurableApplicationContext) field(nativeBusiness(), "context");
        var mutations = business.getBean(ArtifactMutationService.class);
        var slot = ArtifactMutationService.class.getDeclaredField("pipelineDeletion");
        slot.setAccessible(true);
        var original = (ArtifactMutationService.PipelineDeletion) slot.get(mutations);
        slot.set(mutations, (ArtifactMutationService.PipelineDeletion) (pipeline, hash) -> {
            var command = original.prepare(pipeline, hash);
            return () -> {
                barrier.run();
                command.run();
            };
        });
        return () -> slot.set(mutations, original);
    }

    /** Start the successor only once DELETE has reserved its wait, then close the old pass during claim IO. */
    void deleteDuringLateClaim(PipelineIntentScope scope, Runnable delete) throws Exception {
        deleteDuringLateClaim(scope, delete, false);
    }

    void deleteDuringLateClaim(PipelineIntentScope scope, Runnable delete, boolean timeoutWorker) throws Exception {
        var owner = field(convergenceDriver(), "actuation");
        endClaim(owner, scope);
        var permit = owner.getClass().getDeclaredMethod("permit", PipelineIntentScope.class);
        var enter = owner.getClass().getDeclaredMethod("enterPass", PipelineIntentScope.class);
        permit.setAccessible(true);
        enter.setAccessible(true);
        var acquiring = new java.util.concurrent.CompletableFuture<Void>();
        var release = new java.util.concurrent.CompletableFuture<Void>();
        var worker = new java.util.concurrent.FutureTask<>(() -> {
            var result = permit.invoke(owner, scope);
            if (timeoutWorker) {
                if (field(result, "claim") != null) throw new AssertionError("timed-out worker acquired a claim");
                return false;
            }
            var claim = (WorkloadClaim) field(result, "claim");
            if (claim == null) throw new AssertionError("successor claim denied");
            synchronized (owner) {
                // Run the next tick after the handoff pass closes but before DELETE polls again.
                ((AutoCloseable) enter.invoke(owner, scope)).close();
                var next = (WorkloadClaim) field(permit.invoke(owner, scope), "claim");
                if (next == null || !WorkloadClaimFence.from(claim).equals(WorkloadClaimFence.from(next))) {
                    throw new AssertionError("next tick did not reuse the handed-off claim");
                }
                try (var pass = (AutoCloseable) enter.invoke(owner, scope)) { return true; }
            }
        });
        try (var barrier = aroundPipelineClaim((candidate, acquired) -> {
            if (!acquired && scope.equals(candidate) && acquiring.complete(null)) {
                release.orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
                if (timeoutWorker) throw new io.tapstate.core.common.TapstateException(
                        io.tapstate.spi.store.IoError.STORE_UNAVAILABLE,
                        java.util.Map.of("detail", "MongoOperationTimeoutException"), null);
            }
        })) {
            duringLocalPass(scope, java.util.concurrent.Executors.callable(delete), () -> {
                Thread.startVirtualThread(worker);
                acquiring.orTimeout(3, java.util.concurrent.TimeUnit.SECONDS).join();
                java.util.concurrent.CompletableFuture.delayedExecutor(300, java.util.concurrent.TimeUnit.MILLISECONDS)
                        .execute(() -> release.complete(null));
            });
            worker.get(5, java.util.concurrent.TimeUnit.SECONDS);
        } finally {
            release.complete(null);
            worker.cancel(true);
        }
    }

    /** Forces the next scheduled sample to exercise the normal position reader. */
    void forgetCombinedObservation(String pipeline) throws ReflectiveOperationException {
        Object sampling = field(field(convergenceDriver(), "scoped"), "observations");
        var forget = sampling.getClass().getDeclaredMethod("forget", String.class);
        forget.setAccessible(true);
        forget.invoke(sampling, pipeline);
    }

    /** Serialize a profiler window with this server's startup and hourly catalog scans. */
    void betweenStorageInspections(Runnable observation) throws Exception {
        var inspection = field(nativeBusiness(), "storageInspection");
        var timer = (ScheduledThreadPoolExecutor) field(inspection, "timer");
        betweenStorageInspections(timer, Duration.ofMinutes(1), observation);
    }

    static void betweenStorageInspections(ScheduledThreadPoolExecutor timer, Duration timeout, Runnable observation)
            throws Exception {
        if (timer.getCorePoolSize() != 1) throw new AssertionError("storage inspections must be serial");
        // A cancelled FutureTask discards late failures. The outer future still tracks cleanup.
        var observationFailure = new AtomicReference<Throwable>();
        var window = new FutureTask<>(() -> {
            try {
                observation.run();
            } catch (RuntimeException | Error failure) {
                observationFailure.set(failure);
                throw failure;
            }
        }, null);
        var finished = timer.submit(window);
        try {
            window.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException failure) {
            if (failure.getCause() instanceof RuntimeException runtime) throw runtime;
            if (failure.getCause() instanceof Error error) throw error;
            throw failure;
        } catch (TimeoutException | InterruptedException aborted) {
            window.cancel(true);
            try {
                finished.get(5, TimeUnit.SECONDS);
                var cleanup = observationFailure.get();
                if (cleanup != null) aborted.addSuppressed(cleanup);
            } catch (InterruptedException interrupted) {
                aborted.addSuppressed(interrupted);
                Thread.currentThread().interrupt();
            } catch (ExecutionException | TimeoutException cleanup) {
                aborted.addSuppressed(cleanup);
            }
            throw aborted;
        }
    }

    /** Leave the first shared reservation to the Pipeline while other maintenance continues. */
    void deferSourceLogReconciliation() throws Exception {
        var context = (ConfigurableApplicationContext) field(nativeBusiness(), "context");
        var coordinator = context.getBean("pipelineCaptureCoordinator");
        var maintenance = (java.util.concurrent.ScheduledExecutorService) field(coordinator, "maintenance");
        var next = coordinator.getClass().getDeclaredField("nextSourceReconcile");
        next.setAccessible(true);
        maintenance.submit(() -> {
            next.setLong(coordinator, System.nanoTime() + java.time.Duration.ofHours(1).toNanos());
            return null;
        }).get(10, java.util.concurrent.TimeUnit.SECONDS);
    }

    /** Hold one scheduled start between registration and control submission until real maintenance reclaims it. */
    AutoCloseable awaitValidationReclamation(java.util.concurrent.atomic.AtomicBoolean reclaimed)
            throws ReflectiveOperationException {
        var business = (ConfigurableApplicationContext) field(nativeBusiness(), "context");
        var coordinator = business.getBean("nativeValidationStartCoordinator");
        var entries = (java.util.Map<?, ?>) field(coordinator, "entries");
        var resources = field(coordinator, "resources");
        var active = resources.getClass().getDeclaredField("active");
        active.setAccessible(true);
        var original = (Runnable) active.get(resources);
        var armed = new java.util.concurrent.atomic.AtomicBoolean(true);
        active.set(resources, (Runnable) () -> {
            original.run();
            if (!armed.get() || !StackWalker.getInstance().walk(frames -> frames.anyMatch(frame ->
                    frame.getClassName().equals(coordinator.getClass().getName())
                            && frame.getMethodName().equals("scheduled"))) || !armed.compareAndSet(true, false)) return;
            synchronized (entries) {
                if (entries.size() != 1) throw new AssertionError("expected one pending scheduled start");
            }
            Await.until("expired validation memo reclamation", java.time.Duration.ofSeconds(40),
                    () -> { synchronized (entries) { return entries.isEmpty(); } }, () -> "memo still present");
            reclaimed.set(true);
        });
        return () -> active.set(resources, original);
    }

    /** Stop the next snapshot after registration, before the caller can hand off its first row. */
    AutoCloseable cancelNextRegisteredSnapshot() throws ReflectiveOperationException {
        var context = (ConfigurableApplicationContext) field(nativeBusiness(), "context");
        var runtime = (io.tapstate.runtime.srs.NativeSrsCaptureRunUnit)
                field(context.getBean("pipelineCaptureCoordinator"), "runtime");
        var slot = runtime.getClass().getDeclaredField("snapshots");
        slot.setAccessible(true);
        var original = slot.get(runtime);
        var armed = new java.util.concurrent.atomic.AtomicBoolean(true);
        var observed = java.lang.reflect.Proxy.newProxyInstance(java.util.Set.class.getClassLoader(),
                new Class<?>[]{java.util.Set.class}, (proxy, method, args) -> {
                    Object result;
                    try { result = method.invoke(original, args); }
                    catch (java.lang.reflect.InvocationTargetException failure) { throw failure.getCause(); }
                    if ("add".equals(method.getName()) && Boolean.TRUE.equals(result) && armed.compareAndSet(true, false))
                        runtime.stopSnapshot((io.tapstate.runtime.srs.CaptureRun) args[0]);
                    return result;
                });
        slot.set(runtime, observed);
        return () -> slot.set(runtime, original);
    }

    /** Hold one real start between committing capture preparation and opening the shared origin. */
    @SuppressWarnings("unchecked")
    AutoCloseable beforeResolvingSharedCaptureSource(String sourceId, Consumer<Object> before) throws ReflectiveOperationException {
        var owners = refreshedContexts.stream().filter(owner -> owner.isActive() && belongsToThisServer(owner)
                && owner.containsLocalBean("pipelineCaptureCoordinator")).toList();
        if (owners.size() != 1) throw new AssertionError("expected one native capture coordinator: " + owners.size());
        var coordinator = owners.getFirst().getBean("pipelineCaptureCoordinator");
        var identities = coordinator.getClass().getDeclaredField("sharedStartupSourceIdentities");
        identities.setAccessible(true);
        var original = (Function<String, ?>) identities.get(coordinator);
        Function<String, ?> held = id -> {
            if (sourceId.equals(id)) before.accept(coordinator);
            return original.apply(id);
        };
        identities.set(coordinator, held);
        return () -> identities.set(coordinator, original);
    }

    /** Mutation control that makes periodic samples and lifecycle passes compete for one worker. */
    AutoCloseable serializeConvergenceAndObservations() throws ReflectiveOperationException {
        var driver = convergenceDriver();
        var lifecycle = field(field(driver, "pipelineConvergences"), "work");
        var workers = (java.util.concurrent.ThreadPoolExecutor) field(lifecycle, "workers");
        var observations = field(driver, "periodicObservations");
        var observationWorkers = org.springframework.util.ReflectionUtils.findField(observations.getClass(), "workers");
        if (observationWorkers == null) throw new AssertionError("no periodic observation executor");
        org.springframework.util.ReflectionUtils.makeAccessible(observationWorkers);
        var original = observationWorkers.get(observations);
        int core = workers.getCorePoolSize();
        int max = workers.getMaximumPoolSize();
        workers.setCorePoolSize(1);
        workers.setMaximumPoolSize(1);
        observationWorkers.set(observations, workers);
        return () -> {
            observationWorkers.set(observations, original);
            workers.setMaximumPoolSize(max);
            workers.setCorePoolSize(core);
        };
    }

    private static Runnable synchronousPublishingPass(Object driver) {
        var method = org.springframework.util.ReflectionUtils.findMethod(driver.getClass(),"reconcile");
        if (method == null) throw new AssertionError("the native synchronous pass is missing");
        org.springframework.util.ReflectionUtils.makeAccessible(method);
        return () -> {
            awaitPublishingIdle(driver);
            org.springframework.util.ReflectionUtils.invokeMethod(method,driver);
        };
    }

    private static void awaitPublishingIdle(Object driver) {
        var scanning = (java.util.concurrent.atomic.AtomicBoolean) field(driver,"scanning");
        var active = (java.util.Set<?>) field(field(driver,"passes"),"active");
        Await.until("all cancelled publishing work to finish",java.time.Duration.ofSeconds(30),
                () -> !scanning.get() && active.isEmpty(),() -> "active Pipeline passes=" + active);
    }

    private static Object field(Object owner,String name) {
        var field = org.springframework.util.ReflectionUtils.findField(owner.getClass(),name);
        if (field == null) throw new AssertionError("missing native field " + name);
        org.springframework.util.ReflectionUtils.makeAccessible(field);
        return org.springframework.util.ReflectionUtils.getField(field,owner);
    }

    private boolean belongsToThisServer(ConfigurableApplicationContext candidate) {
        for (org.springframework.context.ApplicationContext owner = candidate; owner != null; owner = owner.getParent())
            if (owner == context) return true;
        return false;
    }

    /** Records the outcome after the real browser finishes closing its subscription. */
    void observeTailReleases(Runnable released, java.util.function.Consumer<Throwable> failed)
            throws ReflectiveOperationException {
        var business = (ConfigurableApplicationContext) field(nativeBusiness(), "context");
        var service = business.getBean(io.tapstate.control.core.DataBrowserService.class);
        var probe = io.tapstate.control.core.DataBrowserService.class.getDeclaredField("tailProbe");
        probe.setAccessible(true);
        var original = (io.tapstate.runtime.probe.DataBrowserTailProbe) probe.get(service);
        io.tapstate.runtime.probe.DataBrowserTailProbe observed = (config, request, listener) -> {
            var subscription = original.tail(config, request, listener);
            return () -> {
                try {
                    subscription.close();
                } catch (RuntimeException | Error failure) {
                    failed.accept(failure);
                    throw failure;
                }
                released.run();
            };
        };
        probe.set(service, observed);
    }

    /** Interleave one real write after the first inventory read, leaving any recheck untouched. */
    AutoCloseable afterStartInventory(String pipeline, Runnable action) throws ReflectiveOperationException {
        var business = (ConfigurableApplicationContext) field(nativeBusiness(), "context");
        var tracking = business.getBean(ArtifactStore.class);
        var delegate = tracking.getClass().getDeclaredField("delegate");
        delegate.setAccessible(true);
        var original = delegate.get(tracking);
        var armed = new java.util.concurrent.atomic.AtomicBoolean(true);
        var observed = java.lang.reflect.Proxy.newProxyInstance(ArtifactStore.class.getClassLoader(),
                new Class<?>[]{ArtifactStore.class}, (proxy, method, args) -> {
                    Object result;
                    try { result = method.invoke(original, args); }
                    catch (java.lang.reflect.InvocationTargetException failure) { throw failure.getCause(); }
                    if (method.getName().equals("runtimeStartInventory") && pipeline.equals(args[0])
                            && armed.compareAndSet(true, false)) action.run();
                    return result;
                });
        delegate.set(tracking, observed);
        return () -> {
            delegate.set(tracking, original);
            if (armed.get()) throw new AssertionError("No inventory read for " + pipeline);
        };
    }

    AutoCloseable afterExplainObservation(Runnable action) throws ReflectiveOperationException {
        var service = refreshedContexts.stream().filter(owner -> owner.isActive() && belongsToThisServer(owner))
                .filter(owner -> owner.getBeanFactory().containsLocalBean("pipelineExplainService"))
                .findFirst().orElseThrow().getBean("pipelineExplainService");
        var selected = service.getClass().getDeclaredField("observations");
        selected.setAccessible(true);
        var original = selected.get(service);
        var port = io.tapstate.spi.store.ObservationStore.class;
        var observed = java.lang.reflect.Proxy.newProxyInstance(port.getClassLoader(), new Class<?>[]{port},
                (proxy, method, args) -> {
                    try {
                        Object result = method.invoke(original, args);
                        if (method.getName().equals("read")) action.run();
                        return result;
                    } catch (java.lang.reflect.InvocationTargetException failure) {
                        throw failure.getCause();
                    }
                });
        selected.set(service, observed);
        return () -> selected.set(service, original);
    }

    /** Injects an owned fault after HTTP admission and before the real atomic authoring write. */
    AutoCloseable aroundAuthoringWrite(Runnable before, Runnable after) throws ReflectiveOperationException {
        var services = new java.util.HashSet<io.tapstate.control.core.ApplyService>();
        for (var owner : refreshedContexts) {
            if (owner.isActive() && belongsToThisServer(owner))
                services.addAll(owner.getBeansOfType(io.tapstate.control.core.ApplyService.class).values());
        }
        if (services.size() != 1) throw new AssertionError("expected one native apply service: " + services.size());
        var service = services.iterator().next();
        var selected = service.getClass().getDeclaredField("store");
        selected.setAccessible(true);
        var original = selected.get(service);
        var armed = new java.util.concurrent.atomic.AtomicBoolean(true);
        var observed = java.lang.reflect.Proxy.newProxyInstance(io.tapstate.spi.store.ArtifactStore.class.getClassLoader(),
                new Class<?>[]{io.tapstate.spi.store.ArtifactStore.class}, (proxy, method, args) -> {
                    boolean write = (method.getName().equals("saveAll") || method.getName().equals("writeAll"))
                            && armed.compareAndSet(true, false);
                    if (write) before.run();
                    try { return method.invoke(original, args); }
                    catch (java.lang.reflect.InvocationTargetException failed) { throw failed.getCause(); }
                    finally { if (write) after.run(); }
                });
        selected.set(service, observed);
        return () -> selected.set(service, original);
    }

    /** Observe the real selected guard on its executing thread; the original check always runs. */
    AutoCloseable observeManagedAuthorization(java.util.function.Consumer<String> before,
            java.util.function.BiConsumer<String, java.util.Map<String, Object>> after) {
        String name = "managedAuthenticationContexts";
        var beans = (org.springframework.beans.factory.support.DefaultListableBeanFactory) context.getBeanFactory();
        var original = beans.getBean(name, io.tapstate.control.core.ManagedAuthenticationContext.Provider.class);
        io.tapstate.control.core.ManagedAuthenticationContext.Provider observed = () -> {
            var selected = original.current();
            if (selected == null) return null;
            return new io.tapstate.control.core.ManagedAuthenticationContext(selected.service(), () -> {
                try (var measurement = io.tapstate.adapters.mongostore.MongoHttpDiagnosticsScope.open()) {
                    String thread = Thread.currentThread().getName();
                    before.accept(thread);
                    selected.requireActive().run();
                    after.accept(thread, measurement.snapshot());
                }
            });
        };
        beans.destroySingleton(name);
        beans.registerSingleton(name, observed);
        return () -> {
            if (beans.getSingleton(name) != observed) throw new AssertionError("the observed context provider changed");
            beans.destroySingleton(name);
            beans.registerSingleton(name, original);
        };
    }

    @Override
    public void close() {
        try { context.close(); }
        finally {
            refreshedContexts.clear();
            if (ownsStagingDirectory) ServerHandle.discardStagingDirectory(stagingDirectory);
        }
    }
}
