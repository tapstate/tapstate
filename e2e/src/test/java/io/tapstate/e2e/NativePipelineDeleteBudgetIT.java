package io.tapstate.e2e;

import com.mongodb.client.MongoClients;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.adapters.mongostore.MongoHttpDiagnosticsScope;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.spi.store.PipelineRetirementRequest;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.testsupport.RequiresDocker;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.filter.OncePerRequestFilter;

import static org.assertj.core.api.Assertions.assertThat;

/** Counts the actual request-thread Mongo work, including security and transaction completion. */
@RequiresDocker
class NativePipelineDeleteBudgetIT {
    // One-table fixture budgets include authentication, lazy schema checks, and transaction completion.
    private static final int PREPARED_MAX_COMMANDS = 700;
    private static final int UNPREPARED_MAX_COMMANDS = 600;
    private static final int MAX_LIST_COLLECTIONS = 12;
    private static final int MAX_LIST_INDEXES = 48;
    private static final int MAX_CACHE_IDENTITY_WRITES = 2;
    // Under a tight concurrent authWriteFence loop on cache_identity._id="cluster", retirement's single
    // claimAdmissionFence write can incur bounded transient WiredTiger retries without starving auth writes.
    private static final int CONTENDED_MAX_CACHE_IDENTITY_WRITES = 6;
    private static final int CONTENDED_MAX_CACHE_IDENTITY_FAILURES = 4;
    private static final ConcurrentLinkedQueue<Map<String, Object>> READINGS = new ConcurrentLinkedQueue<>();

    @Configuration(proxyBeanMethods = false)
    public static class ProbeConfiguration {
        @Bean FilterRegistrationBean<OncePerRequestFilter> nativeDeletionCommandProbe() {
            var registration = new FilterRegistrationBean<OncePerRequestFilter>();
            registration.setOrder(Integer.MIN_VALUE);
            registration.setFilter(new OncePerRequestFilter() {
                @Override protected boolean shouldNotFilter(HttpServletRequest request) {
                    return !"DELETE".equals(request.getMethod());
                }
                @Override protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response,
                        FilterChain chain) throws ServletException, IOException {
                    try (var scope = MongoHttpDiagnosticsScope.open()) {
                        try { chain.doFilter(request, response); }
                        finally { READINGS.add(scope.snapshot()); }
                    }
                }
            });
            return registration;
        }
    }

    @TempDir
    Path directory;

    @Test void preparedAndUnpreparedFixturesStayWithinTheirRequestThreadCommandBudgets() throws Exception {
        READINGS.clear();
        try (var storage = PreparedNativeStore.create();
             var server = InProcessServer.startPrepared(storage,
                     java.util.List.of("--spring.main.sources=" + ProbeConfiguration.class.getName()))) {
            var running = RunningPipeline.started(server, directory, storage);
            var control = running.control();
            running.stopAndSettle(false);
            control.deleteArtifact(running.pipelineId(), control.contentHash(running.pipelineId()));
            var prepared = Await.answered("the prepared DELETE request's own Mongo receipt",
                    Duration.ofSeconds(5), () -> Optional.ofNullable(READINGS.poll()));
            requireBudget("prepared", prepared, PREPARED_MAX_COMMANDS);
            requireDeleteCommandShape("prepared", prepared);
            assertThat(control.artifact(running.pipelineId())).isEmpty();
            System.out.println("DELETE_MONGO_BUDGET prepared=" + JsonWriter.write(prepared));

            String empty = "unstarted_delete_budget";
            control.apply(Map.of("source.tap.yml", Workspaces.cdcSourceYaml(running.sourceId(), directory.resolve(running.sourceId())),
                    "target.tap.yml", Workspaces.targetYaml(running.targetId(), running.targetDirectory()),
                    "unstarted.tap.yml", Workspaces.pipelineYaml(empty, running.sourceId(), running.targetId(), "orders")));
            control.deleteArtifact(empty, control.contentHash(empty));
            var unprepared = Await.answered("the unprepared DELETE request's own Mongo receipt",
                    Duration.ofSeconds(5), () -> Optional.ofNullable(READINGS.poll()));
            requireBudget("unprepared", unprepared, UNPREPARED_MAX_COMMANDS);
            requireDeleteCommandShape("unprepared", unprepared);
            assertThat(control.artifact(empty)).isEmpty();
            assertThat(READINGS).isEmpty();
            System.out.println("DELETE_MONGO_BUDGET unprepared=" + JsonWriter.write(unprepared));
        } finally { READINGS.clear(); }
    }

    @Test void oneStoppedDeleteWaitsForALateLocalClaimWithinItsCommandBudget() throws Exception {
        deleteDuringLateClaim(false);
    }

    @Test void oneStoppedDeleteAcquiresControlAfterALateWorkerClaimTimesOut() throws Exception {
        deleteDuringLateClaim(true);
    }

    private void deleteDuringLateClaim(boolean timeoutWorker) throws Exception {
        READINGS.clear();
        try (var storage = PreparedNativeStore.create();
             var server = InProcessServer.startPrepared(storage,
                     List.of("--spring.main.sources=" + ProbeConfiguration.class.getName()));
             var configuration = MongoConfigurationDomain.openExisting(
                     new MongoConnectionSettings(storage.configurationUri(), null, Duration.ofSeconds(5)))) {
            var running = RunningPipeline.started(server, directory, storage);
            var control = running.control();
            String pipeline = running.pipelineId();
            running.stopAndSettle(false);
            assertThat(server.stopPublishingObservations()).isOne();
            server.awaitStopWorkerIdle(pipeline);
            var scope = configuration.preparations().read(pipeline).orElseThrow().scope();
            String hash = control.contentHash(pipeline);
            server.deleteDuringLateClaim(scope, () -> control.deleteArtifact(pipeline, hash), timeoutWorker);
            assertThat(control.artifact(pipeline)).isEmpty();
            assertThat(READINGS).singleElement().satisfies(receipt ->
                    requireBudget("late-claim", receipt, PREPARED_MAX_COMMANDS));
        } finally { READINGS.clear(); }
    }

    @Test void oneDeleteWaitsForALateClaimWhenThePipelineStopsDuringAudit() throws Exception {
        READINGS.clear();
        try (var storage = PreparedNativeStore.create();
             var server = InProcessServer.startPrepared(storage,
                     List.of("--spring.main.sources=" + ProbeConfiguration.class.getName()));
             var configuration = MongoConfigurationDomain.openExisting(
                     new MongoConnectionSettings(storage.configurationUri(), null, Duration.ofSeconds(5)))) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            var running = RunningPipeline.applied(control, directory);
            String pipeline = running.pipelineId();
            String hash = control.contentHash(pipeline);
            var prepared = new CompletableFuture<Void>();
            var resume = new CompletableFuture<Void>();
            try (var barrier = server.beforeDeletionRuns(() -> {
                prepared.complete(null);
                resume.orTimeout(25, TimeUnit.SECONDS).join();
            })) {
                var deletion = CompletableFuture.runAsync(() -> control.deleteArtifact(pipeline, hash));
                try {
                    CompletableFuture.anyOf(prepared, deletion).get(5, TimeUnit.SECONDS);
                    assertThat(prepared).isCompleted();
                    running.start();
                    running.stopAndSettle(false);
                    assertThat(server.stopPublishingObservations()).isOne();
                    server.awaitStopWorkerIdle(pipeline);
                    var scope = configuration.preparations().read(pipeline).orElseThrow().scope();
                    server.deleteDuringLateClaim(scope, () -> {
                        resume.complete(null);
                        deletion.join();
                    });
                } finally {
                    resume.completeExceptionally(new IllegalStateException("test interrupted"));
                }
            }
            assertThat(control.artifact(pipeline)).isEmpty();
            assertThat(READINGS).singleElement().satisfies(receipt ->
                    requireBudget("stop-during-audit", receipt, PREPARED_MAX_COMMANDS));
        } finally { READINGS.clear(); }
    }

    @Test void stopPurgeAndDeleteDoNotStarveConcurrentCacheIdentityAuthWrites() throws Exception {
        READINGS.clear();
        try (var storage = PreparedNativeStore.create();
             var server = InProcessServer.startPrepared(storage,
                     List.of("--spring.main.sources=" + ProbeConfiguration.class.getName()))) {
            var running = RunningPipeline.started(server, directory, storage);
            var control = running.control();
            var keepWriting = new AtomicBoolean(true);
            var started = new CountDownLatch(1);
            var writes = new AtomicInteger();
            var writerFailure = new AtomicReference<Throwable>();
            try (var contender = MongoClients.create(storage.cacheUri())) {
                var identity = SystemCollections.CACHE_IDENTITY.on(contender.getDatabase(storage.cacheDatabase()));
                var writer = Thread.ofVirtual().start(() -> {
                    try {
                        while (keepWriting.get()) {
                            identity.findOneAndUpdate(
                                    new Document("_id", "cluster"),
                                    new Document("$inc", new Document("authWriteFence", 1L)),
                                    new FindOneAndUpdateOptions().maxTime(1500, TimeUnit.MILLISECONDS));
                            if (writes.incrementAndGet() == 1) started.countDown();
                            Thread.yield();
                        }
                    } catch (Throwable failure) {
                        writerFailure.compareAndSet(null, failure);
                        started.countDown();
                    }
                });
                try {
                    assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
                    assertThat(writerFailure.get()).isNull();
                    running.stopAndSettle(true);
                    control.deleteArtifact(running.pipelineId(), control.contentHash(running.pipelineId()));
                } finally {
                    keepWriting.set(false);
                    writer.join(Duration.ofSeconds(5));
                }
                assertThat(writer.isAlive()).isFalse();
            }
            assertThat(writerFailure.get()).isNull();
            assertThat(writes.get()).isGreaterThan(5);
            var deleted = Await.answered("the stop-purge DELETE request's own Mongo receipt",
                    Duration.ofSeconds(5), () -> Optional.ofNullable(READINGS.poll()));
            requireBudget("stop-purge-delete", deleted, PREPARED_MAX_COMMANDS);
            requireDeleteCommandShape("stop-purge-delete", deleted,
                    CONTENDED_MAX_CACHE_IDENTITY_WRITES, CONTENDED_MAX_CACHE_IDENTITY_FAILURES);
            assertThat(control.artifact(running.pipelineId())).isEmpty();
        } finally { READINGS.clear(); }
    }

    @Test void retiringPipelineReportsStoppedAndResumesDeletionOverHttp() throws Exception {
        READINGS.clear();
        try (var storage = PreparedNativeStore.create();
             var server = InProcessServer.startPrepared(storage,
                     List.of("--spring.main.sources=" + ProbeConfiguration.class.getName()))) {
            var running = RunningPipeline.started(server, directory, storage);
            var control = running.control();
            String pipelineId = running.pipelineId();
            running.stopAndSettle(false);
            String hash = control.contentHash(pipelineId);

            // Simulate an interrupted deletion that transitioned CONFIG to RETIRING before completion.
            try (var configuration = MongoConfigurationDomain.openExisting(
                        new MongoConnectionSettings(storage.configurationUri(), null, Duration.ofSeconds(5)));
                 var cache = MongoCacheDomain.connect(
                        new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,
                                storage.cacheUri(), storage.cacheDatabase(), null),
                        Duration.ofSeconds(5), "retiring-e2e")) {
                var scope = configuration.preparations().read(pipelineId).orElseThrow().scope();
                var business = configuration.bindings().cachePreparation().orElseThrow().businessScope();
                var claim = cache.workloadClaims(business).readPipeline(scope).orElseThrow().claim();
                long epoch = cache.pipelineStates(scope).read(pipelineId).orElseThrow().epoch();
                var request = new PipelineRetirementRequest("interrupted-delete", scope, hash,
                        Optional.of(new PipelineRetirementRequest.CacheOriginal(WorkloadClaimFence.from(claim), epoch)));
                configuration.retirements().begin(request);
            }

            Map<String, Object> status = control.pipelineStatus(pipelineId);
            assertThat(status)
                    .containsEntry("state", "STOPPED")
                    .containsEntry("displayState", "STOPPED")
                    .containsEntry("desiredState", "STOPPED")
                    .doesNotContainKey("stopState")
                    .doesNotContainKey("observedState");
            assertThat(control.pipelines())
                    .contains("\"id\":\"" + pipelineId + "\"")
                    .contains("\"displayState\":\"STOPPED\"")
                    .doesNotContain("\"displayState\":\"STOPPING\"");

            // Resume DELETE over HTTP while concurrent alert writes update configuration_version.
            var keepWriting = new AtomicBoolean(true);
            var started = new CountDownLatch(1);
            var writes = new AtomicInteger();
            var writerFailure = new AtomicReference<Throwable>();
            try (var contender = MongoClients.create(storage.configurationUri())) {
                var versions = SystemCollections.CONFIGURATION_VERSION.on(
                        contender.getDatabase(storage.configurationDatabase()));
                var writer = Thread.ofVirtual().start(() -> {
                    try {
                        while (keepWriting.get()) {
                            versions.updateOne(new Document("_id", "configuration"),
                                    new Document("$inc", new Document("alertWriteFence", 1L)));
                            if (writes.incrementAndGet() == 1) started.countDown();
                        }
                    } catch (Throwable failure) {
                        writerFailure.compareAndSet(null, failure);
                        started.countDown();
                    }
                });
                try {
                    assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
                    assertThat(writerFailure.get()).isNull();
                    control.deleteArtifact(pipelineId, hash);
                } finally {
                    keepWriting.set(false);
                    writer.join(Duration.ofSeconds(5));
                }
                assertThat(writer.isAlive()).isFalse();
            }
            assertThat(writerFailure.get()).isNull();
            assertThat(writes.get()).isGreaterThan(1);
            var resumed = Await.answered("the resumed DELETE request's own Mongo receipt",
                    Duration.ofSeconds(5), () -> Optional.ofNullable(READINGS.poll()));
            requireBudget("resumed", resumed, PREPARED_MAX_COMMANDS);
            requireDeleteCommandShape("resumed", resumed);
            assertThat(control.artifact(pipelineId)).isEmpty();
        } finally { READINGS.clear(); }
    }

    @Test void completedPipelineDeletesDirectlyWithoutStopping() throws Exception {
        READINGS.clear();
        try (var storage = PreparedNativeStore.create();
             var server = InProcessServer.startPrepared(storage,
                     List.of("--spring.main.sources=" + ProbeConfiguration.class.getName()))) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(
                    E2eConnectorJar.CONNECTOR_ID, Files.readAllBytes(E2eConnectorJar.buildInto(directory)));

            String sourceId = "completed_src";
            String targetId = "completed_tgt";
            String pipelineId = "completed_delete_pipeline";
            Path sourceDir = Files.createDirectories(directory.resolve(sourceId));
            Path targetDir = Files.createDirectories(directory.resolve(targetId));
            new FileEndpoints().seed(EndpointAddress.uri(sourceDir.toString()), "orders", SeedRows.generated(4));

            Map<String, String> resources = new LinkedHashMap<>();
            resources.put(sourceId + ".tap.yml", """
                    version: tapstate/v1
                    kind: source
                    id: %s
                    connector: %s
                    config: { uri: "%s" }
                    mode: snapshot
                    tables: [ orders ]
                    """.formatted(sourceId, E2eConnectorJar.CONNECTOR_ID, sourceDir));
            resources.put(targetId + ".tap.yml", Workspaces.targetYaml(targetId, targetDir));
            resources.put(pipelineId + ".tap.yml", """
                    version: tapstate/v1
                    kind: pipeline
                    id: %s
                    source: %s
                    settings: { read_mode: snapshot_only }
                    transforms:
                      - { id: %s_step, from: [ orders ], type: filter, expr: "op != 'x'" }
                    serve:
                      from: %s_step
                      sync:
                        - source: %s
                    """.formatted(pipelineId, sourceId, pipelineId, pipelineId, targetId));

            control.discoverSchema(sourceId, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", sourceDir.toString()));
            control.apply(resources);
            control.lifecycle(pipelineId, LifecycleVerb.START);

            Await.until(pipelineId + " to reach COMPLETED",
                    () -> control.state(pipelineId).filter(PipelineState.COMPLETED::equals).isPresent(),
                    () -> String.valueOf(control.state(pipelineId)));
            assertThat(control.pipelineStatus(pipelineId))
                    .containsEntry("state", "COMPLETED")
                    .containsEntry("desiredState", "RUNNING");

            control.deleteArtifact(pipelineId, control.contentHash(pipelineId));
            var completedDelete = Await.answered("the completed DELETE request's own Mongo receipt",
                    Duration.ofSeconds(5), () -> Optional.ofNullable(READINGS.poll()));
            requireBudget("completed", completedDelete, PREPARED_MAX_COMMANDS);
            requireDeleteCommandShape("completed", completedDelete);
            assertThat(control.artifact(pipelineId)).isEmpty();

            String unpreparedId = "unprepared_delete_pipeline";
            control.apply(Map.of(
                    sourceId + ".tap.yml", resources.get(sourceId + ".tap.yml"),
                    targetId + ".tap.yml", resources.get(targetId + ".tap.yml"),
                    unpreparedId + ".tap.yml", Workspaces.pipelineYaml(unpreparedId, sourceId, targetId, "orders")));
            control.deleteArtifact(unpreparedId, control.contentHash(unpreparedId));
            var unpreparedDelete = Await.answered("the unprepared DELETE request's own Mongo receipt",
                    Duration.ofSeconds(5), () -> Optional.ofNullable(READINGS.poll()));
            requireBudget("unprepared", unpreparedDelete, UNPREPARED_MAX_COMMANDS);
            requireDeleteCommandShape("unprepared", unpreparedDelete);
            assertThat(control.artifact(unpreparedId)).isEmpty();
        } finally { READINGS.clear(); }
    }
    private static void requireBudget(String fixture, Map<String, Object> receipt, int maximum) {
        assertThat(receipt).as("%s DELETE Mongo receipt: %s",fixture,receipt).containsEntry("complete", true).containsEntry("pending_commands", 0)
                .containsEntry("unmatched_completions", 0).containsEntry("unclosed_stages", 0);
        var driver = (Map<?, ?>) receipt.get("mongo");
        long started = ((Number) driver.get("started")).longValue();
        assertThat(started).as("%s DELETE command budget %d; Mongo receipt: %s",fixture,maximum,receipt)
                .isBetween(1L, (long) maximum);
        assertThat(((Number) driver.get("completed")).longValue()).as("%s DELETE completions: %s",fixture,receipt).isEqualTo(started);
    }

    private static void requireDeleteCommandShape(String fixture, Map<String, Object> receipt) {
        requireDeleteCommandShape(fixture, receipt, MAX_CACHE_IDENTITY_WRITES, 0);
    }

    @SuppressWarnings("unchecked")
    private static void requireDeleteCommandShape(String fixture, Map<String, Object> receipt,
            int maxCacheIdentityWrites, int maxCacheIdentityFailures) {
        var groups = (List<Map<String, Object>>) receipt.get("mongo_groups");
        long listCollections = 0;
        long listIndexes = 0;
        long cacheIdentityWrites = 0;
        long cacheIdentityFailures = 0;
        long clusterKeyWrites = 0;
        long clusterKeyFailures = 0;
        for (var group : groups) {
            String command = String.valueOf(group.get("command"));
            String collection = String.valueOf(group.get("collection"));
            long started = ((Number) group.get("started")).longValue();
            long failures = ((Number) group.get("failures")).longValue();
            if ("listCollections".equals(command)) listCollections += started;
            if ("listIndexes".equals(command)) listIndexes += started;
            if ("cache_identity".equals(collection)) {
                if ("update".equals(command) || "findAndModify".equals(command)) cacheIdentityWrites += started;
                cacheIdentityFailures += failures;
            }
            if ("cluster_keys".equals(collection)) {
                if ("update".equals(command) || "findAndModify".equals(command)) clusterKeyWrites += started;
                clusterKeyFailures += failures;
            }
        }
        assertThat(listCollections).as("%s listCollections count", fixture).isLessThanOrEqualTo(MAX_LIST_COLLECTIONS);
        assertThat(listIndexes).as("%s listIndexes count", fixture).isLessThanOrEqualTo(MAX_LIST_INDEXES);
        assertThat(cacheIdentityWrites).as("%s cache_identity writes", fixture).isLessThanOrEqualTo(maxCacheIdentityWrites);
        assertThat(cacheIdentityFailures).as("%s cache_identity failures", fixture).isLessThanOrEqualTo(maxCacheIdentityFailures);
        assertThat(clusterKeyWrites).as("%s cluster_keys writes", fixture).isZero();
        assertThat(clusterKeyFailures).as("%s cluster_keys failures", fixture).isZero();
    }

}
