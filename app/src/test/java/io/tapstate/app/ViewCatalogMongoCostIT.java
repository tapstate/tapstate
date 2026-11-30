package io.tapstate.app;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.tapstate.adapters.mongostore.MongoHttpDiagnosticsScope;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.control.core.Scope;
import io.tapstate.control.core.TokenSecrets;
import io.tapstate.control.core.TokenService;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.TableRef;
import io.tapstate.spi.store.DiscoveredSourceModel;
import io.tapstate.spi.store.SourceModel;
import io.tapstate.spi.store.SourceTable;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.spi.store.StorePort;
import io.tapstate.testsupport.RequiresDocker;
import jakarta.servlet.Filter;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.core.Ordered;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.InstanceOfAssertFactories.MAP;

/** Measures the authenticated OP catalog with real stores and no active CDC. */
@RequiresDocker
class ViewCatalogMongoCostIT {
    private static final int DELAY_MS = 45;
    private static final String FIRST_COLLECTION = "out_0_table_0";
    private static final List<String> DELAYED_COMMANDS = List.of("find", "aggregate", "getMore", "commitTransaction");
    private static final Document TARGET_STATS = new Document("$or", List.of(
            new Document("command.collStats", FIRST_COLLECTION),
            new Document("command.aggregate", FIRST_COLLECTION)
                    .append("command.pipeline.0.$collStats", new Document("$exists", true))));
    private static final LinkedBlockingQueue<Map<String, Object>> RECORDINGS = new LinkedBlockingQueue<>();

    @Container
    private static final MongoDBContainer MONGO = new MongoDBContainer(
            DockerImageName.parse(System.getProperty("tapstate.test.view-catalog.mongo-image", "mongo:7.0"))
                    .asCompatibleSubstituteFor("mongo"))
            .withCommand("--replSet", "docker-rs", "--bind_ip_all", "--setParameter", "enableTestCommands=1")
            .withTmpFs(Map.of("/data/db", "rw,size=512m", "/data/configdb", "rw,size=16m"));

    @TempDir Path work;

    @Test
    void unrelatedSourcesDoNotAddPointReadsToThePopulatedCatalog() throws Exception {
        var storage = NativeAppStorage.prepare(MONGO.getReplicaSetUrl("view_catalog_config"),
                MONGO.getReplicaSetUrl("view_catalog_cache"), MONGO.getReplicaSetUrl("view_catalog_master"),
                StorageBinding.Mode.OP, "view-catalog-cost");
        Path seeds = Files.createDirectory(work.resolve("seeds"));
        Files.copy(CloudConnectorTestInputs.seedDirectory().resolve("mongodb-connector.jar"),
                seeds.resolve("mongodb-connector.jar"));
        try (var mongo = MongoClients.create(MONGO.getReplicaSetUrl());
                var application = new SpringApplicationBuilder(Bootstrap.class, Measurements.class)
                        .environment(CloudFixtureEnvironment.isolated()).run(
                                "--server.address=127.0.0.1", "--server.port=0", "--logging.level.root=ERROR",
                                "--tapstate.store.mongo.uri=" + storage.configurationUri(),
                                "--tapstate.control.auth.jwt-secret=local-view-catalog-fixture-signing-key",
                                "--tapstate.hz.member-port=0", "--tapstate.hz.jet.cooperative-thread-count=2",
                                "--SDK_STATUS_SENDER_ENABLED=false",
                                "--tapstate.log.dir=" + work.resolve("logs"),
                                "--tapstate.connectors.seed-dir=" + seeds,
                                "--tapstate.connectors.plugins-dir=" + work.resolve("plugins"));
                var http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()) {
            NativeAppStorage.awaitBusiness(application);
            var store = NativeAppStorage.business(application).getBean(StorePort.class);
            seed(store);
            var target = mongo.getDatabase(storage.masterDatabase());
            target.getCollection(FIRST_COLLECTION).insertOne(new Document("_id", "one"));
            target.runCommand(new Document("profile", 2).append("filter", TARGET_STATS));
            var targetStats = new TargetStats(target);

            String origin = "http://127.0.0.1:"
                    + ((WebServerApplicationContext) application).getWebServer().getPort();
            String token = login(http, origin);
            targetStats.read(http, origin, token, 0);
            var baseline = targetStats.read(http, origin, token, 0);
            var repeated = targetStats.read(http, origin, token, 0);

            var admin = mongo.getDatabase("admin");
            admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "alwaysOn")
                    .append("data", new Document("failCommands", DELAYED_COMMANDS)
                            .append("blockConnection", true).append("blockTimeMS", DELAY_MS)));
            try {
                for (int sample = 0; sample < 2; sample++) {
                    var delayed = targetStats.read(http, origin, token, DELAY_MS);
                    assertThat(delayed.body()).isEqualTo(baseline.body());
                    assertThat(delayed.commands()).isEqualTo(baseline.commands());
                    assertThat(delayed.driverMillis()).isGreaterThan(repeated.driverMillis());
                }
            } finally {
                admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
            }
            assertThat(repeated.body()).isEqualTo(baseline.body());
            assertThat(repeated.commands()).isEqualTo(baseline.commands());
            assertCatalog(baseline.body());

            String responseFile = System.getProperty("tapstate.test.view-catalog.response-file");
            if (responseFile != null) Files.writeString(Path.of(responseFile), JsonWriter.write(baseline.body()));

            var configuration = application.getBean(StorageRoot.class).runtime().requireConfiguration();
            var tokens = new TokenService(configuration.tokens(), application.getBean(TokenSecrets.class), Clock.systemUTC());
            assertThat(readCatalog(http, origin, tokens.create(Scope.READ), 0).body()).isEqualTo(baseline.body());
            for (String credential : List.of("", "invalid")) {
                var request = HttpRequest.newBuilder(URI.create(origin + "/api/views"))
                        .timeout(Duration.ofSeconds(15)).header("Origin", origin).GET();
                if (!credential.isEmpty()) request.header("Authorization", "Bearer " + credential);
                assertThat(http.send(request.build(), HttpResponse.BodyHandlers.discarding()).statusCode()).isEqualTo(401);
                assertThat(RECORDINGS.poll(5, TimeUnit.SECONDS)).isNotNull();
            }

            store.artifacts().saveAll(unrelatedSources(12, 16));
            var expanded = readCatalog(http, origin, token, 0);
            assertThat(expanded.body()).isEqualTo(baseline.body());
            assertThat(expanded.inventoryFinds() - baseline.inventoryFinds())
                    .as("additional Source and Pipeline finds for four Sources that no Pipeline references")
                    .isLessThanOrEqualTo(2);
        }
    }

    private static void seed(StorePort store) {
        var parser = new DslParser();
        var sources = new ArrayList<Resource>(unrelatedSources(0, 12));
        for (int index = 0; index < 17; index++) {
            sources.add(source("input-" + index, List.of(TableRef.regex("table_.*"))));
        }
        sources.add(source("undiscovered", List.of(TableRef.regex("missing_.*"))));
        store.artifacts().saveAll(sources);
        for (int index = 0; index < 17; index++) {
            var tables = IntStream.range(0, index == 16 ? 4 : 10)
                    .mapToObj(table -> new SourceTable("table_" + table, List.of(), List.of(), List.of()))
                    .toList();
            store.schemas().save(new DiscoveredSourceModel("input-" + index, "mongodb", 1, new SourceModel(tables)));
        }
        var pipelines = new ArrayList<Resource>();
        for (int index = 0; index < 20; index++) {
            String input = "input-" + (index % 16);
            pipelines.add(parser.parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: pipeline-%02d
                    source: %s
                    serve:
                      from: %s
                      sync: [{id: sink, source: views, rename: {prefix: out_%d_}}]
                    """.formatted(index, input, input, index)));
        }
        pipelines.add(parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: pipeline-20
                source: [input-16, undiscovered]
                serve:
                  from: [input-16, undiscovered]
                  sync: [{id: sink, source: views, rename: {prefix: out_20_}}]
                view: {id: materialized, from: input-16.table_0, primary_key: _id}
                """));
        store.artifacts().saveAll(pipelines);
    }

    private static List<Resource> unrelatedSources(int from, int to) {
        return IntStream.range(from, to).mapToObj(index -> (Resource) source("unrelated-" + index, null)).toList();
    }

    private static SourceResource source(String id, List<TableRef> tables) {
        return new SourceResource(id, null, "mongodb",
                Map.of("isUri", true, "uri", MONGO.getReplicaSetUrl(id)), null, tables, null, null);
    }

    private static String login(HttpClient http, String origin) throws Exception {
        String body = JsonWriter.write(Map.of("username", NativeAppStorage.USERNAME,
                "password", NativeAppStorage.PASSWORD, "createSession", false));
        var request = HttpRequest.newBuilder(URI.create(origin + "/auth/login")).timeout(Duration.ofSeconds(15))
                .header("Content-Type", "application/json").header("Origin", origin)
                .POST(HttpRequest.BodyPublishers.ofString(body)).build();
        var response = http.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(200);
        return (String) ((Map<?, ?>) JsonReader.parse(response.body())).get("token");
    }

    private static Sample readCatalog(HttpClient http, String origin, String token, int delayMillis) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(origin + "/api/views")).timeout(Duration.ofSeconds(30))
                .header("Authorization", "Bearer " + token).header("Origin", origin).GET().build();
        long started = System.nanoTime();
        var response = http.send(request, HttpResponse.BodyHandlers.ofString());
        long elapsed = Duration.ofNanos(System.nanoTime() - started).toMillis();
        var diagnostics = RECORDINGS.poll(5, TimeUnit.SECONDS);
        assertThat(diagnostics).isNotNull();
        assertThat(diagnostics).containsEntry("complete", true);
        var mongo = (Map<?, ?>) diagnostics.get("mongo");
        var groups = (List<?>) diagnostics.get("mongo_groups");
        long inventoryFinds = groups.stream().map(Map.class::cast).filter(group ->
                "find".equals(group.get("command")) && List.of(SystemCollections.SOURCES.collectionName(),
                        SystemCollections.PIPELINES.collectionName()).contains(group.get("collection")))
                .mapToLong(group -> ((Number) group.get("started")).longValue()).sum();
        long commands = ((Number) mongo.get("started")).longValue();
        double driverMillis = ((Number) mongo.get("driver_ms")).doubleValue();
        System.out.printf("VIEW_CATALOG delayMs=%d status=%d elapsedMs=%d commands=%d inventoryFinds=%d driverMs=%.1f%n",
                delayMillis, response.statusCode(), elapsed, commands, inventoryFinds, driverMillis);
        System.out.println("VIEW_CATALOG_DIAGNOSTICS " + JsonWriter.write(diagnostics));
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
        var body = (Map<?, ?>) JsonReader.parse(response.body());
        for (Object item : (List<?>) body.get("items")) {
            var status = (Map<?, ?>) ((Map<?, ?>) item).get("status");
            for (String clockField : List.of("refreshedAt", "observationAgeSeconds", "staleSeconds")) {
                status.remove(clockField);
            }
        }
        return new Sample(body, commands, inventoryFinds, driverMillis);
    }

    private static void assertCatalog(Map<?, ?> body) {
        var items = (List<?>) body.get("items");
        assertThat(items).hasSize(205);
        assertThat(items.stream().map(Map.class::cast).map(row -> (String) row.get("id")).toList()).isSorted();
        var first = (Map<?, ?>) items.getFirst();
        assertThat(first.get("location")).asInstanceOf(MAP).containsEntry("collection", FIRST_COLLECTION);
        assertThat(((Number) first.get("documents")).longValue()).isOne();
        assertThat(first.get("status")).asInstanceOf(MAP).containsEntry("reason", "not-loaded");
        assertThat((List<?>) body.get("unresolved")).singleElement().satisfies(value ->
                assertThat(value).asInstanceOf(MAP).containsEntry("code", "TS0360004"));
    }

    private record Sample(Map<?, ?> body, long commands, long inventoryFinds, double driverMillis) { }

    private static final class TargetStats {
        private final MongoDatabase target;
        private long commands;
        private long millis;

        TargetStats(MongoDatabase target) { this.target = target; }

        Sample read(HttpClient http, String origin, String token, int delayMillis) throws Exception {
            var catalog = readCatalog(http, origin, token, delayMillis);
            var stats = target.getCollection("system.profile").aggregate(List.of(new Document("$match", TARGET_STATS), new Document("$group",
                    new Document("_id", null).append("commands", new Document("$sum", 1))
                            .append("millis", new Document("$sum", "$millis"))))).first();
            assertThat(stats).isNotNull();
            long nextCommands = ((Number) stats.get("commands")).longValue();
            long nextMillis = ((Number) stats.get("millis")).longValue();
            assertThat(nextCommands - commands).as("target stats commands per request").isOne();
            System.out.printf("VIEW_CATALOG_TARGET delayMs=%d commands=%d serverMs=%d%n",
                    delayMillis, nextCommands - commands, nextMillis - millis);
            commands = nextCommands;
            millis = nextMillis;
            return catalog;
        }
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class Measurements {
        @Bean
        FilterRegistrationBean<Filter> viewsMeasurements() {
            Filter filter = (request, response, chain) -> {
                try (var scope = MongoHttpDiagnosticsScope.open()) {
                    try {
                        chain.doFilter(request, response);
                    } finally {
                        RECORDINGS.add(scope.snapshot());
                    }
                }
            };
            var registration = new FilterRegistrationBean<>(filter);
            registration.addUrlPatterns("/api/views");
            registration.setOrder(Ordered.HIGHEST_PRECEDENCE);
            return registration;
        }
    }
}
