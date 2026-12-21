package io.tapstate.e2e;

import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.MongoHttpDiagnosticsScope;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.testsupport.RequiresDocker;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end witness for persisted target-confirmed {@code lastIncrementalEvent} watermarks across
 * multi-source CDC delivery, retained stop, clear-state stop, pipeline delete reclamation, and
 * constant MongoDB command budget on {@code GET /api/pipelines/{id}/status}.
 */
@RequiresDocker
class LastIncrementalEventWatermarkIT {

    private static final ConcurrentLinkedQueue<Map<String, Object>> READINGS = new ConcurrentLinkedQueue<>();

    @TempDir
    Path directory;

    @Test
    void multiSourceLastIncrementalEventSurvivesRetainedAndClearedStopsWithZeroExtraStatusCommands() throws Exception {
        READINGS.clear();
        try (var storage = PreparedNativeStore.create();
             var server = InProcessServer.startPrepared(storage,
                     List.of("--spring.main.sources=" + ProbeConfiguration.class.getName()))) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(
                    E2eConnectorJar.CONNECTOR_ID, Files.readAllBytes(E2eConnectorJar.buildInto(directory)));

            Path srcADir = Files.createDirectories(directory.resolve("src_a"));
            Path srcBDir = Files.createDirectories(directory.resolve("src_b"));
            Path dstDir = Files.createDirectories(directory.resolve("dst"));

            var endpoints = new FileEndpoints();
            endpoints.seed(EndpointAddress.uri(srcADir.toString()), "orders_a", SeedRows.generated(2));
            endpoints.seed(EndpointAddress.uri(srcBDir.toString()), "orders_b", SeedRows.generated(2));

            Map<String, String> resources = new LinkedHashMap<>();
            resources.put("src_a.tap.yml", Workspaces.cdcSourceYaml("src_a", srcADir, List.of("orders_a"),
                    Map.of("start_after_existing_rows", "true")));
            resources.put("src_b.tap.yml", Workspaces.cdcSourceYaml("src_b", srcBDir, List.of("orders_b"),
                    Map.of("start_after_existing_rows", "true")));
            resources.put("dst.tap.yml", Workspaces.targetYaml("dst", dstDir));
            resources.put("multi.tap.yml", Workspaces.pipelineYaml(
                    "multi_watermark", List.of("src_a", "src_b"), "dst", List.of("orders_a", "orders_b")));

            control.discoverSchema("src_a", E2eConnectorJar.CONNECTOR_ID, Map.of("uri", srcADir.toString()));
            control.discoverSchema("src_b", E2eConnectorJar.CONNECTOR_ID, Map.of("uri", srcBDir.toString()));
            control.apply(resources);
            control.lifecycle("multi_watermark", LifecycleVerb.START);

            Await.until("multi_watermark running and snapshot landed",
                    () -> control.state("multi_watermark").filter(PipelineState.RUNNING::equals).isPresent()
                            && endpoints.count(EndpointAddress.uri(dstDir.toString()), "orders_a") >= 2
                            && endpoints.count(EndpointAddress.uri(dstDir.toString()), "orders_b") >= 2,
                    () -> "state=" + control.state("multi_watermark"));

            // Snapshot rows must not fabricate lastIncrementalEvent; also capture baseline status command budget.
            READINGS.clear();
            Map<String, Object> baselineStatus = control.pipelineStatus("multi_watermark");
            assertThat(baselineStatus).doesNotContainKey("lastIncrementalEvent");
            Map<String, Object> baselineReading = requestReading();
            long baselineObsCommands = collectionCommands(baselineReading, storage.cacheDatabase(),
                    SystemCollections.CACHE_PIPELINE_OBSERVATION.collectionName());
            long baselineTotalCommands = totalCommands(baselineReading);

            // Drive CDC inserts on src_a first and wait until src_a is observed before driving src_b.
            endpoints.cdc(EndpointAddress.uri(srcADir.toString()), "orders_a", CdcOp.INSERT, 1);
            Await.until("orders_a CDC settled",
                    () -> endpoints.count(EndpointAddress.uri(dstDir.toString()), "orders_a") >= 3,
                    () -> "orders_a=" + endpoints.count(EndpointAddress.uri(dstDir.toString()), "orders_a"));
            Await.answered("src_a present in lastIncrementalEvent",
                    Duration.ofSeconds(15), () -> {
                        Map<String, Object> status = control.pipelineStatus("multi_watermark");
                        @SuppressWarnings("unchecked")
                        Map<String, Object> lastInc = (Map<String, Object>) status.get("lastIncrementalEvent");
                        if (lastInc == null) {
                            return Optional.empty();
                        }
                        @SuppressWarnings("unchecked")
                        Map<String, Object> bySource = (Map<String, Object>) lastInc.get("bySource");
                        return bySource != null && bySource.containsKey("src_a")
                                ? Optional.of(lastInc)
                                : Optional.empty();
                    });
            endpoints.cdc(EndpointAddress.uri(srcBDir.toString()), "orders_b", CdcOp.INSERT, 1);
            Await.until("orders_b CDC settled",
                    () -> endpoints.count(EndpointAddress.uri(dstDir.toString()), "orders_b") >= 3,
                    () -> "orders_b=" + endpoints.count(EndpointAddress.uri(dstDir.toString()), "orders_b"));

            // Wait for observation publish to expose both source bindings in lastIncrementalEvent.
            Map<String, Object> runningWatermark = Await.answered("both sources present in lastIncrementalEvent",
                    Duration.ofSeconds(15), () -> {
                        Map<String, Object> status = control.pipelineStatus("multi_watermark");
                        @SuppressWarnings("unchecked")
                        Map<String, Object> lastInc = (Map<String, Object>) status.get("lastIncrementalEvent");
                        if (lastInc == null) {
                            return Optional.empty();
                        }
                        @SuppressWarnings("unchecked")
                        Map<String, Object> bySource = (Map<String, Object>) lastInc.get("bySource");
                        if (bySource != null && bySource.containsKey("src_a") && bySource.containsKey("src_b")) {
                            return Optional.of(lastInc);
                        }
                        return Optional.empty();
                    });

            READINGS.clear();
            control.pipelineStatus("multi_watermark");
            Map<String, Object> runningWithWatermarkReading = requestReading();
            assertThat(collectionCommands(runningWithWatermarkReading, storage.cacheDatabase(),
                    SystemCollections.CACHE_PIPELINE_OBSERVATION.collectionName()))
                    .as("running status with lastIncrementalEvent must not add observation commands")
                    .isLessThanOrEqualTo(baselineObsCommands);
            assertThat(totalCommands(runningWithWatermarkReading))
                    .as("running status with lastIncrementalEvent must not add MongoDB commands")
                    .isLessThanOrEqualTo(baselineTotalCommands);

            Instant at = Instant.parse((String) runningWatermark.get("at"));
            @SuppressWarnings("unchecked")
            Map<String, String> bySource = (Map<String, String>) runningWatermark.get("bySource");
            Instant tsA = Instant.parse(bySource.get("src_a"));
            Instant tsB = Instant.parse(bySource.get("src_b"));
            Instant expectedMin = tsA.isBefore(tsB) ? tsA : tsB;
            assertThat(at).isEqualTo(expectedMin);
            assertThat(tsB).isAfterOrEqualTo(tsA);

            // Retained stop preserves lastIncrementalEvent.
            control.stop("multi_watermark", false);
            Await.until("multi_watermark retained stop",
                    () -> control.state("multi_watermark").filter(PipelineState.STOPPED::equals).isPresent(),
                    () -> String.valueOf(control.state("multi_watermark")));
            Map<String, Object> retainedStatus = control.pipelineStatus("multi_watermark");
            assertThat(retainedStatus).containsEntry("stopState", "RETAINED");
            assertThat(retainedStatus).containsEntry("lastIncrementalEvent", runningWatermark);

            // Clear-state stop rebuild preserves lastIncrementalEvent and keeps status read at zero extra commands.
            String window = System.getProperty("tapstate.e2e.watermarkClaimWindow", "");
            var entered = new CountDownLatch(1);
            var release = new CompletableFuture<Void>();
            try (var barrier = window.isEmpty() ? null : server.aroundPipelineClaim((scope, acquired) -> {
                if (scope.pipelineId().equals("multi_watermark") && scope.stateGeneration() == 2
                        && window.equals(acquired ? "after" : "before")) {
                    System.out.println("Watermark claim " + window + " " + scope);
                    entered.countDown();
                    release.orTimeout(15, TimeUnit.SECONDS).join();
                }
            })) {
                control.stop("multi_watermark", true);
                Await.until("multi_watermark cleared stop",
                        () -> "CLEARED".equals(control.pipelineStatus("multi_watermark").get("stopState")),
                        () -> String.valueOf(control.pipelineStatus("multi_watermark").get("stopState")));
                if (barrier != null && !entered.await(10, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("The cleared generation did not reach the claim barrier");
                }
                READINGS.clear();
                Map<String, Object> clearedStatus = control.pipelineStatus("multi_watermark");
                Map<String, Object> clearedReading = requestReading();
                assertThat(clearedStatus).containsEntry("stopState", "CLEARED");
                assertThat(clearedStatus).containsEntry("lastIncrementalEvent", runningWatermark);

                long clearedObsCommands = collectionCommands(clearedReading, storage.cacheDatabase(),
                        SystemCollections.CACHE_PIPELINE_OBSERVATION.collectionName());
                long clearedTotalCommands = totalCommands(clearedReading);
                if (barrier != null) {
                    System.out.println("Baseline receipt " + baselineReading);
                    System.out.println("Cleared receipt " + clearedReading);
                }
                assertThat(clearedObsCommands)
                        .as("status read with lastIncrementalEvent must not issue extra observation collection commands")
                        .isLessThanOrEqualTo(baselineObsCommands);
                assertThat(clearedTotalCommands)
                        .as("status read with lastIncrementalEvent must stay within baseline total MongoDB commands")
                        .isLessThanOrEqualTo(baselineTotalCommands);

                // Deleting the pipeline reclaims its CACHE observation and lastIncrementalEvent.
                String hash = control.contentHash("multi_watermark");
                if (barrier != null) {
                    // Let a waiting DELETE proceed within its local pass budget, without a second request.
                    CompletableFuture.delayedExecutor(1200, TimeUnit.MILLISECONDS).execute(() -> release.complete(null));
                    System.out.println("Deleting multi_watermark with hash " + hash);
                }
                control.deleteArtifact("multi_watermark", hash);
            } finally {
                release.complete(null);
            }
            try (var cacheClient = MongoClients.create(storage.cacheUri())) {
                var obsCollection = SystemCollections.CACHE_PIPELINE_OBSERVATION
                        .on(cacheClient.getDatabase(storage.cacheDatabase()));
                assertThat(obsCollection.countDocuments(new Document("pipelineId", "multi_watermark")))
                        .as("deleting the pipeline must reclaim all CACHE observation documents and watermarks")
                        .isZero();
            }
        } finally {
            READINGS.clear();
        }
    }

    private static long totalCommands(Map<String, Object> reading) {
        return ((Number) ((Map<?, ?>) reading.get("mongo")).get("started")).longValue();
    }

    private static long collectionCommands(Map<String, Object> reading, String database, String collection) {
        return ((List<?>) reading.get("mongo_groups")).stream().map(group -> (Map<?, ?>) group)
                .filter(group -> database.equals(group.get("database")))
                .filter(group -> collection.equals(group.get("collection")))
                .mapToLong(group -> ((Number) group.get("started")).longValue()).sum();
    }

    private static Map<String, Object> requestReading() {
        var reading = Await.answered("the pipeline status HTTP request's Mongo receipt",
                Duration.ofSeconds(5), () -> Optional.ofNullable(READINGS.poll()));
        assertThat(reading).containsEntry("complete", true);
        return reading;
    }

    @Configuration(proxyBeanMethods = false)
    public static class ProbeConfiguration {
        @Bean
        FilterRegistrationBean<OncePerRequestFilter> pipelineStatusCommandProbe() {
            var registration = new FilterRegistrationBean<OncePerRequestFilter>();
            registration.setOrder(Integer.MIN_VALUE);
            registration.setFilter(new OncePerRequestFilter() {
                @Override
                protected boolean shouldNotFilter(HttpServletRequest request) {
                    String path = request.getRequestURI();
                    return !"GET".equals(request.getMethod()) || !path.matches("/api/pipelines/[^/]+/status");
                }

                @Override
                protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response,
                        FilterChain chain) throws ServletException, IOException {
                    try (var scope = MongoHttpDiagnosticsScope.open()) {
                        try {
                            chain.doFilter(request, response);
                        } finally {
                            READINGS.add(scope.snapshot());
                        }
                    }
                }
            });
            return registration;
        }
    }
}
