package io.tapstate.e2e;

import io.tapstate.testsupport.RequiresCloudReleaseInputs;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.MongoHttpDiagnosticsScope;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.testsupport.RequiresDocker;
import jakarta.servlet.Filter;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.utility.DockerImageName;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.InstanceOfAssertFactories.map;

/** Cloud Cookie catalog reads with CONFIG latency isolated from CACHE and application data. */
@RequiresDocker
@RequiresCloudReleaseInputs
class CloudCatalogConfigLatencyIT {
    private static final int SAMPLES_PER_DELAY = 3;
    private static final String PIPELINE = "latency-flow";
    private static final String SOURCE = "latency-source";
    private static final String VIEW = "latency-view";
    private static final String NESTED_PIPELINE = "latency-nested";
    private static final String NESTED_SOURCE = "nested-source";
    private static final String NESTED_DETAIL = "/api/pipelines/" + NESTED_PIPELINE;
    private static final String PIPELINE_STATUS = "/api/pipelines/" + PIPELINE + "/status";
    private static final List<String> PATHS = List.of("/api/pipelines", "/api/pipelines/" + PIPELINE,
            PIPELINE_STATUS, "/api/views", "/api/auth/me", "/api/cluster/context", "/api/storage/status",
            "/auth/exchange");
    private static final LinkedBlockingQueue<Map<String, Object>> READS = new LinkedBlockingQueue<>();

    @Test
    @Timeout(value = 5, unit = TimeUnit.MINUTES)
    void catalogReadsStayBelowOneSecondWithRemoteConfigurationLatency() throws Exception {
        int delayMillis = Integer.getInteger("tapstate.e2e.cloud-config-delay-ms", 70);
        assertThat(delayMillis).isPositive();
        var samples = new ArrayList<Sample>();
        try (var config = new MongoDBContainer(DockerImageName.parse("mongo:7.0"))
                .withTmpFs(Map.of("/data/db", "rw,size=512m", "/data/configdb", "rw,size=16m"))
                .withCreateContainerCmdModifier(command -> command.getHostConfig()
                        .withMemory(768L * 1024 * 1024).withNanoCPUs(1_000_000_000L))
                .withCommand("--replSet", "docker-rs", "--bind_ip_all", "--wiredTigerCacheSizeGB", "0.25",
                        "--setParameter", "enableTestCommands=1")) {
            io.tapstate.testsupport.ContainerLabels.configure(config);
            config.start();
            try (var storage = PreparedNativeStore.createCloud(config::getReplicaSetUrl);
                 var runtime = new AtlasRuntime(storage);
                 var server = runtime.launch(Tiers.IN_PROCESS,
                         List.of("--spring.main.sources=" + Measurements.class.getName()));
                 var raw = MongoClients.create(storage.configurationUri());
                 var data = MongoClients.create(storage.masterUri())) {
                var control = runtime.control(server, true);
                prepare(control, storage, data);
                for (String path : PATHS) request(control, storage, runtime, server, path, 0);
                for (int repeat = 0; repeat < SAMPLES_PER_DELAY; repeat++) {
                    var delays = repeat % 2 == 0 ? List.of(0, delayMillis) : List.of(delayMillis, 0);
                    for (int millis : delays) for (String path : PATHS) {
                        delay(raw, millis);
                        try {
                            var sample = request(control, storage, runtime, server, path, millis);
                            samples.add(sample);
                            System.out.println("CLOUD_CATALOG_CONFIG_SAMPLE " + JsonWriter.write(sample.report()));
                        } finally {
                            delay(raw, 0);
                        }
                    }
                }
                prepareNestedDetail(control, storage, data);
                READS.clear();
                request(control, storage, runtime, server, NESTED_DETAIL, 0);
                delay(raw, delayMillis);
                try {
                    var nested = request(control, storage, runtime, server, NESTED_DETAIL, delayMillis);
                    assertThat(nested.elapsedMillis()).as("three-table nested detail with remote CONFIG").isLessThan(1000);
                    assertThat(nested.groups()).filteredOn(group -> "config".equals(group.get("domain"))
                            && "aggregate".equals(group.get("command")) && "sources".equals(group.get("collection")))
                            .singleElement().satisfies(group -> assertThat(group.get("count")).isEqualTo(1L));
                } finally {
                    delay(raw, 0);
                }
                // Initial sign-in, the warm-up, and one fresh code per measured exchange.
                runtime.assertAuthenticationBoundary(2 + 2 * SAMPLES_PER_DELAY);
            }
        } finally {
            READS.clear();
        }
        for (String path : PATHS) for (int millis : List.of(0, delayMillis)) {
            var times = samples.stream().filter(sample -> sample.path().equals(path) && sample.delayMillis() == millis)
                    .mapToLong(Sample::elapsedMillis).sorted().toArray();
            assertThat(times).as(path + " at " + millis + "ms").hasSize(SAMPLES_PER_DELAY);
            long overOneSecond = java.util.Arrays.stream(times).filter(time -> time >= 1000).count();
            System.out.printf(java.util.Locale.ROOT,
                    "CLOUD_CATALOG_CONFIG_SUMMARY path=%s delay_ms=%d samples=%d median_ms=%d max_ms=%d over_1s=%d%n",
                    path, millis, times.length, times[times.length / 2], times[times.length - 1], overOneSecond);
        }
        assertThat(samples.stream().filter(sample -> sample.elapsedMillis() >= 1000)
                .map(sample -> sample.path() + " (" + sample.delayMillis() + "ms CONFIG): " + sample.elapsedMillis() + "ms"))
                .as("HTTP samples reaching one second").isEmpty();
    }

    private static void prepare(ControlPlane control, PreparedNativeStore storage, MongoClient data) {
        var database = data.getDatabase(storage.masterDatabase());
        database.getCollection("orders").insertOne(new Document("_id", "row-1").append("value", 1));
        Map<String, Object> config = Map.of("isUri", true, "uri", storage.masterUri());
        control.apply(Map.of("source.tap.yml", "version: tapstate/v1\nkind: source\nid: " + SOURCE
                        + "\nconnector: mongodb\nconfig: " + JsonWriter.write(config) + "\nmode: cdc\ntables: [orders]\n",
                "pipeline.tap.yml", "version: tapstate/v1\nkind: pipeline\nid: " + PIPELINE
                        + "\nsource: " + SOURCE + "\nview: {id: " + VIEW + ", from: orders, primary_key: _id}\n"));
        control.discoverSchema(SOURCE, "mongodb", config);
        control.lifecycle(PIPELINE, LifecycleVerb.START);
        Await.until("the Cloud pipeline to publish its first view row", Duration.ofSeconds(90),
                () -> database.getCollection(VIEW).countDocuments() == 1,
                () -> "view row count=" + database.getCollection(VIEW).countDocuments());
        control.stop(PIPELINE, false);
        Await.until("the prepared Cloud pipeline to retain its stopped state",
                () -> control.state(PIPELINE).filter(PipelineState.STOPPED::equals).isPresent(),
                () -> String.valueOf(control.state(PIPELINE)));
        READS.clear();
    }

    private static void prepareNestedDetail(ControlPlane control, PreparedNativeStore storage, MongoClient data) {
        var database = data.getDatabase(storage.masterDatabase());
        database.getCollection("lines").insertOne(new Document("_id", "line-1").append("order_id", "row-1"));
        database.getCollection("customers").insertOne(new Document("_id", "customer-1").append("order_id", "row-1"));
        Map<String, Object> settings = Map.of("isUri", true, "uri", storage.masterUri());
        control.apply(Map.of("nested-source.tap.yml", """
                        version: tapstate/v1
                        kind: source
                        id: %s
                        connector: mongodb
                        config: %s
                        mode: cdc
                        tables: [orders, lines, customers]
                        """.formatted(NESTED_SOURCE, JsonWriter.write(settings)),
                "nested-target.tap.yml", """
                        version: tapstate/v1
                        kind: source
                        id: nested-target
                        connector: mongodb
                        config: %s
                        """.formatted(JsonWriter.write(settings)),
                "nested-pipeline.tap.yml", """
                        version: tapstate/v1
                        kind: pipeline
                        id: %s
                        source: %s
                        transforms:
                          - id: assembled
                            type: nest
                            from: {r: orders, l: lines, c: customers}
                            root:
                              from: r
                              key: [_id]
                              embed:
                                - {from: l, on: {order_id: _id}, as: array, path: lines, arrayKey: [_id]}
                                - {from: c, on: {order_id: _id}, as: object, path: customer}
                        serve: {from: assembled, sync: [{source: nested-target}]}
                        """.formatted(NESTED_PIPELINE, NESTED_SOURCE)));
        control.discoverSchema(NESTED_SOURCE, "mongodb", settings);
    }

    private static Sample request(ControlPlane control, PreparedNativeStore storage, AtlasRuntime runtime, ServerHandle server,
            String path, int delayMillis)
            throws InterruptedException {
        long elapsed;
        if (path.equals("/auth/exchange")) {
            String code = runtime.issueExchangeCode(server);
            var exchange = new ControlPlane(server.baseUrl());
            long start = System.nanoTime();
            exchange.exchangeCloudCode(code);
            elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        } else {
            boolean post = path.equals("/api/storage/status");
            long start = System.nanoTime();
            var response = control.sourceResponse(post ? "POST" : "GET", path, post ? Map.of() : null,
                    null, Duration.ofSeconds(30));
            elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertThat(response.statusCode()).as(path + " response status").isEqualTo(200);
            var body = (Map<?, ?>) JsonReader.parse(response.body());
            checkResponse(path, body, storage);
        }
        var receipt = READS.poll(5, TimeUnit.SECONDS);
        assertThat(receipt).containsEntry("complete", true);
        var groups = new ArrayList<Map<String, Object>>();
        long configCommands = 0;
        for (var value : (List<?>) receipt.get("mongo_groups")) {
            var group = (Map<?, ?>) value;
            String domain = "other";
            if (storage.configurationDatabase().equals(group.get("database"))) domain = "config";
            else if (storage.cacheDatabase().equals(group.get("database"))) domain = "cache";
            else if (storage.masterDatabase().equals(group.get("database"))) domain = "master";
            else if ("admin".equals(group.get("database"))) domain = "admin";
            long count = ((Number) group.get("started")).longValue();
            if (domain.equals("config")) configCommands += count;
            groups.add(Map.of("domain", domain, "collection", group.get("collection"),
                    "command", group.get("command"), "count", count));
            assertThat(((Number) group.get("failures")).longValue()).isZero();
        }
        long totalCommands = ((Number) ((Map<?, ?>) receipt.get("mongo")).get("started")).longValue();
        assertThat(configCommands).isPositive();
        if (path.equals("/api/cluster/context") || path.equals("/api/auth/me")) {
            assertThat(domainCommandCount(groups, "config", "find")).as("no full binding find audits for " + path).isZero();
            assertThat(domainCommandCount(groups, "cache", "find")).as("no full cache auth-scope find for " + path).isZero();
            assertThat(domainCommandCount(groups, "cache", "update")).as("no cache_identity write fence update for " + path).isZero();
            assertThat(configCommands).as("request-scoped CONFIG commands for " + path).isLessThanOrEqualTo(3);
            assertThat(totalCommands).as("request-scoped total Mongo commands for " + path).isLessThanOrEqualTo(12);
        }
        return new Sample(path, delayMillis, elapsed, configCommands,
                totalCommands, List.copyOf(groups));
    }

    private static long domainCommandCount(List<Map<String, Object>> groups, String domain, String command) {
        return groups.stream()
                .filter(group -> domain.equals(group.get("domain")) && command.equals(group.get("command")))
                .mapToLong(group -> ((Number) group.get("count")).longValue())
                .sum();
    }

    private static void checkResponse(String path, Map<?, ?> body, PreparedNativeStore storage) {
        var fields = assertThat(body).asInstanceOf(map(String.class, Object.class));
        if (path.equals("/api/pipelines")) {
            assertThat((List<?>) body.get("items")).singleElement().satisfies(item ->
                    assertThat(item).asInstanceOf(map(String.class, Object.class)).containsEntry("id", PIPELINE));
        } else if (path.equals(PIPELINE_STATUS)) {
            fields.containsEntry("pipelineId", PIPELINE).containsEntry("state", "STOPPED")
                    .containsEntry("desiredState", "STOPPED").containsEntry("hasArtifact", true)
                    .containsEntry("stopState", "RETAINED");
            assertThat((List<?>) body.get("connectorVersions")).isNotEmpty();
        } else if (path.equals("/api/views")) {
            assertThat((List<?>) body.get("unresolved")).isEmpty();
            assertThat((List<?>) body.get("items")).singleElement().satisfies(item ->
                    assertThat(item).asInstanceOf(map(String.class, Object.class)).containsEntry("id", PIPELINE + ":" + VIEW));
        } else if (path.equals("/api/auth/me")) {
            fields.containsEntry("principal", AtlasRuntime.USER);
        } else if (path.equals("/api/cluster/context") || path.equals("/api/storage/status")) {
            fields.containsEntry("clusterId", storage.clusterId());
        } else {
            fields.containsEntry("id", path.equals(NESTED_DETAIL) ? NESTED_PIPELINE : PIPELINE);
            assertThat((List<?>) body.get("sources")).singleElement().satisfies(source ->
                    assertThat(source).asInstanceOf(map(String.class, Object.class)).containsEntry("id", path.equals(NESTED_DETAIL) ? NESTED_SOURCE : SOURCE));
            assertThat((List<?>) ((Map<?, ?>) body.get("outputTargets")).get("outputs")).hasSize(1);
        }
    }

    private static void delay(MongoClient raw, int millis) {
        var command = new Document("configureFailPoint", "failCommand").append("mode", millis == 0 ? "off" : "alwaysOn");
        if (millis > 0) command.append("data", new Document("failCommands",
                List.of("find", "aggregate", "getMore", "listIndexes", "commitTransaction"))
                .append("blockConnection", true).append("blockTimeMS", millis));
        raw.getDatabase("admin").runCommand(command);
    }

    private record Sample(String path, int delayMillis, long elapsedMillis, long configCommands,
            long totalCommands, List<Map<String, Object>> groups) {
        Map<String, Object> report() {
            var result = new LinkedHashMap<String, Object>();
            result.put("path", path); result.put("config_delay_ms", delayMillis);
            result.put("elapsed_ms", elapsedMillis); result.put("config_database_commands", configCommands);
            result.put("total_commands", totalCommands); result.put("groups", groups);
            return result;
        }
    }

    @Configuration(proxyBeanMethods = false)
    public static class Measurements {
        @Bean FilterRegistrationBean<Filter> cloudCatalogMeasurements() {
            Filter filter = (request, response, chain) -> {
                try (var scope = MongoHttpDiagnosticsScope.open()) {
                    try { chain.doFilter(request, response); }
                    finally { READS.add(scope.snapshot()); }
                }
            };
            var registration = new FilterRegistrationBean<>(filter);
            registration.addUrlPatterns(PATHS.toArray(String[]::new));
            registration.addUrlPatterns(NESTED_DETAIL);
            registration.setOrder(Ordered.HIGHEST_PRECEDENCE);
            return registration;
        }
    }
}
