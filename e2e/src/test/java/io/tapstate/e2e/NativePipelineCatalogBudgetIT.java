package io.tapstate.e2e;

import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.adapters.mongostore.MongoHttpDiagnosticsScope;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.testsupport.RequiresDocker;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.filter.OncePerRequestFilter;

import static org.assertj.core.api.Assertions.assertThat;

@RequiresDocker
class NativePipelineCatalogBudgetIT {
    private static final ConcurrentLinkedQueue<Map<String, Object>> READINGS = new ConcurrentLinkedQueue<>();

    @Test void aMixedCatalogPageDoesNotAddConfigurationCursorCommands(@TempDir Path directory) throws Exception {
        READINGS.clear();
        try (var storage = PreparedNativeStore.create();
             var server = InProcessServer.startPrepared(storage,
                     List.of("--spring.main.sources=" + ProbeConfiguration.class.getName()))) {
            var running = RunningPipeline.started(server, directory, storage);
            running.stopAndSettle(false);
            var control = running.control();
            assertThat(control.pipelineStatus(running.pipelineId())).containsEntry("stopState", "RETAINED");

            long started = System.nanoTime();
            var detail = control.sourceResponse("GET", "/api/pipelines/" + running.pipelineId(), null, null);
            double detailMillis = (System.nanoTime() - started) / 1_000_000.0;
            assertThat(detail.statusCode()).isEqualTo(200);
            assertThat(((Map<?, ?>) JsonReader.parse(detail.body())).get("outputTargets")).isNotNull();
            var detailReading = requestReading();
            printReading(storage, "detail", detailMillis, detailReading);
            var emptyKinds = List.of(SystemCollections.TRANSFORM_DEFINITIONS.collectionName(),
                    SystemCollections.VIEW_DEFINITIONS.collectionName(), SystemCollections.SERVE_DEFINITIONS.collectionName());
            assertThat(((List<?>) detailReading.get("mongo_groups")).stream().map(group -> (Map<?, ?>) group)
                    .filter(group -> storage.configurationDatabase().equals(group.get("database")))
                    .filter(group -> emptyKinds.contains(group.get("collection")))
                    .mapToLong(group -> ((Number) group.get("started")).longValue()).sum())
                    .as("detail output resolution must not issue separate commands to empty authoring kinds").isZero();

            seedUnpreparedPipelines(storage, running);

            started = System.nanoTime();
            var unpreparedIds = control.pipelineCatalogIds(1);
            double unpreparedMillis = (System.nanoTime() - started) / 1_000_000.0;
            assertThat(unpreparedIds).hasSize(200).startsWith("unprepared_000").endsWith("unprepared_199");
            long unpreparedGetMores = configurationGetMores(storage, "unprepared-page", unpreparedMillis);
            started = System.nanoTime();
            var mixedIds = control.pipelineCatalogIds();
            double mixedMillis = (System.nanoTime() - started) / 1_000_000.0;
            assertThat(mixedIds).hasSize(200).startsWith(running.pipelineId()).endsWith("unprepared_198");
            long mixedGetMores = configurationGetMores(storage, "mixed-page", mixedMillis);
            System.out.printf("CATALOG_CONFIG_GET_MORE unprepared=%d mixed=%d%n", unpreparedGetMores, mixedGetMores);
            assertThat(unpreparedGetMores).isPositive();
            assertThat(mixedGetMores).as("CONFIG getMore commands for one prepared and 199 unprepared pipelines")
                    .isEqualTo(unpreparedGetMores);
        } finally {
            READINGS.clear();
        }
    }

    private static void seedUnpreparedPipelines(PreparedNativeStore storage, RunningPipeline running) {
        var parser = new DslParser();
        var definitions = IntStream.range(0, 200)
                .mapToObj(index -> String.format(Locale.ROOT, "unprepared_%03d", index))
                .map(id -> parser.parse(Workspaces.pipelineYaml(id, running.sourceId(), running.targetId(), "orders")))
                .toList();
        try (var configuration = MongoConfigurationDomain.openExisting(
                new MongoConnectionSettings(storage.configurationUri(), null, Duration.ofSeconds(5)))) {
            configuration.artifacts().saveAll(definitions);
        }
    }

    private static long configurationGetMores(PreparedNativeStore storage, String label, double elapsedMillis) {
        var reading = requestReading();
        printReading(storage, label, elapsedMillis, reading);
        return ((List<?>) reading.get("mongo_groups")).stream().map(group -> (Map<?, ?>) group)
                .filter(group -> storage.configurationDatabase().equals(group.get("database")))
                .filter(group -> "getMore".equalsIgnoreCase((String) group.get("command")))
                .mapToLong(group -> ((Number) group.get("started")).longValue()).sum();
    }

    private static void printReading(PreparedNativeStore storage, String label, double elapsedMillis,
            Map<String, Object> reading) {
        var groups = ((List<?>) reading.get("mongo_groups")).stream().map(group -> (Map<?, ?>) group)
                .map(group -> {
                    String database = "other";
                    if (storage.configurationDatabase().equals(group.get("database"))) database = "config";
                    else if (storage.cacheDatabase().equals(group.get("database"))) database = "cache";
                    else if ("admin".equals(group.get("database"))) database = "admin";
                    return database + "/" + group.get("collection") + "/" + group.get("command") + "=" + group.get("started");
                }).sorted().toList();
        System.out.printf(Locale.ROOT, "PIPELINE_HTTP_BUDGET endpoint=%s elapsed_ms=%.1f mongo_commands=%s groups=%s%n",
                label, elapsedMillis, ((Map<?, ?>) reading.get("mongo")).get("started"), groups);
    }

    private static Map<String, Object> requestReading() {
        var reading = Await.answered("the Pipeline HTTP request's Mongo receipt",
                Duration.ofSeconds(5), () -> Optional.ofNullable(READINGS.poll()));
        assertThat(reading).containsEntry("complete", true);
        return reading;
    }

    @Configuration(proxyBeanMethods = false)
    public static class ProbeConfiguration {
        @Bean FilterRegistrationBean<OncePerRequestFilter> nativeCatalogCommandProbe() {
            var registration = new FilterRegistrationBean<OncePerRequestFilter>();
            registration.setOrder(Integer.MIN_VALUE);
            registration.setFilter(new OncePerRequestFilter() {
                @Override protected boolean shouldNotFilter(HttpServletRequest request) {
                    String path = request.getRequestURI();
                    return !"GET".equals(request.getMethod())
                            || !("/api/pipelines".equals(path) || path.matches("/api/pipelines/[^/]+"));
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
}
