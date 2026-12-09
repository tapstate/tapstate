package io.tapstate.app;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.control.core.Scope;
import io.tapstate.control.core.TokenService;
import io.tapstate.spi.store.ConnectorArtifactMetadata.Origin;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SrsConsumerId;
import io.tapstate.testsupport.RequiresDocker;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.MediaType;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientResponseException;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

@RequiresDocker
class NativeSrsManagementIT {
    @Container
    private static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:7.0"))
            .withCommand("--replSet", "docker-rs", "--bind_ip_all", "--wiredTigerCacheSizeGB", "0.25");

    private static final Duration BOUND = Duration.ofSeconds(60);
    private static final String CONNECTOR_SHA256 = "7fbdbf1ef2965053c9c5e6d28c0c21c3aa2818938ab758b965cc278d61e0c7b4";
    private static final String TABLE = "orders";
    private static final String OTHER = "items";
    private static final String SOURCE_PATH = "/api/sources/input/srs";
    private static final String PIPELINE = "srs_handoff";

    @TempDir
    Path work;

    @Test
    @Timeout(180)
    void rebuildKeepsThePhysicalReplicaAndDoesNotResetItsSibling() throws Exception {
        withApp("srs_management", Set.of(TABLE, OTHER), fixture -> {
            String capture = (String) fixture.get(SOURCE_PATH).get("capture");
            String ordersPath = SOURCE_PATH + "/replicas/" + TABLE;
            String itemsPath = SOURCE_PATH + "/replicas/" + OTHER;
            await().atMost(BOUND).ignoreException(HttpClientErrorException.NotFound.class)
                    .untilAsserted(() -> assertThat(fixture.get(ordersPath + "?capture=" + capture))
                            .containsEntry("state", "EXCLUDED"));
            fixture.updateReplica(TABLE, capture);
            var first = fixture.ready(TABLE, capture);
            fixture.updateReplica(OTHER, capture);
            var sibling = fixture.ready(OTHER, capture);
            String collection = (String) first.get("collection");
            var sourceRows = fixture.source(TABLE);
            var replicas = fixture.cache.getCollection(collection);
            assertThat(replicas.find(new Document("_id", 1L)).first()).containsEntry("payload", TABLE);

            sourceRows.updateOne(new Document("_id", 1L),
                    new Document("$set", new Document("payload", "edited"))
                            .append("$unset", new Document("obsolete", "")));
            await().atMost(BOUND).untilAsserted(() -> {
                assertThat(replicas.find(new Document("_id", 1L)).first()).containsEntry("payload", "edited")
                        .doesNotContainKey("obsolete");
                var log = fixture.get(SOURCE_PATH + "/logs/" + TABLE + "?capture=" + capture);
                assertThat(log).containsEntry("collection", "srs_events").containsKeys("lastDurableTime", "dailyCounts");
                assertThat(log.get("largestWritten")).isInstanceOf(Number.class);
                var detail = fixture.get(ordersPath + "?capture=" + capture);
                assertThat(detail.get("appliedThrough")).isInstanceOf(Number.class);
                assertThat(number(detail, "appliedThrough")).isGreaterThanOrEqualTo(number(log, "largestWritten"));
            });

            var acknowledged = fixture.ready(TABLE, capture);
            long generation = number(acknowledged, "generation");
            long keyVersion = number(acknowledged, "keyVersion");
            long revision = number(acknowledged, "configurationRevision");
            assertThatThrownBy(() -> fixture.post(ordersPath + "/rebuild?capture=" + capture,
                    Map.of("expectedKeyVersion", keyVersion, "expectedGeneration", generation + 1,
                            "configurationRevision", revision)))
                    .isInstanceOfSatisfying(RestClientResponseException.class, error ->
                            assertThat(error.getResponseBodyAsString()).contains(IoError.WORKLOAD_CLAIM_FENCED.code()));
            fixture.post(ordersPath + "/rebuild?capture=" + capture,
                    Map.of("expectedKeyVersion", keyVersion, "expectedGeneration", generation,
                            "configurationRevision", revision));

            await().atMost(BOUND).untilAsserted(() -> {
                var rebuilt = fixture.get(ordersPath + "?capture=" + capture);
                assertThat(rebuilt).containsEntry("collection", collection).containsEntry("state", "READY");
                assertThat(number(rebuilt, "generation")).isGreaterThan(generation);
                assertThat(replicas.find(new Document("_id", 1L)).first()).containsEntry("payload", "edited")
                        .doesNotContainKey("obsolete");
            });
            sourceRows.updateOne(new Document("_id", 1L), new Document("$set", new Document("payload", "after-rebuild")));
            await().atMost(BOUND).untilAsserted(() -> {
                assertThat(replicas.find(new Document("_id", 1L)).first()).containsEntry("payload", "after-rebuild");
                var rebuilt = fixture.get(ordersPath + "?capture=" + capture);
                assertThat(rebuilt.get("appliedThrough")).isInstanceOf(Number.class);
                assertThat(number(rebuilt, "appliedThrough")).isGreaterThan(number(acknowledged, "appliedThrough"));
            });
            assertThat(fixture.get(itemsPath + "?capture=" + capture)).containsEntry("collection", sibling.get("collection"))
                    .containsEntry("generation", sibling.get("generation")).containsEntry("state", "READY");
        });
    }

    @Test
    @Timeout(180)
    void theOriginalPositionSurvivesAPausedSharedToDirectEdit() throws Exception {
        withApp("srs_route", Set.of(TABLE), fixture -> {
            fixture.applyPipeline(true);
            fixture.command("start");
            var target = fixture.target.getCollection(TABLE);
            await().atMost(BOUND).untilAsserted(() ->
                    assertThat(target.find(new Document("_id", 1L)).first()).containsEntry("payload", TABLE));
            fixture.source(TABLE).insertOne(row(2, "confirmed"));
            await().atMost(BOUND).untilAsserted(() ->
                    assertThat(target.find(new Document("_id", 2L)).first()).containsEntry("payload", "confirmed"));
            fixture.command("pause");
            await().atMost(BOUND).untilAsserted(() -> assertThat(fixture.get("/api/pipelines/" + PIPELINE + "/status"))
                    .containsEntry("state", "PAUSED"));

            var generations = SystemCollections.OPERATOR_GENERATIONS.on(fixture.configuration);
            var original = generations.find(new Document("_id", PIPELINE)).first();
            assertThat(original).isNotNull();
            var channel = SystemCollections.DIRECT_CHANNEL_OFFSETS.on(fixture.cache);
            var locator = new Document("_id.scope.pipelineId", PIPELINE);
            assertThat(channel.countDocuments(locator)).isZero();

            fixture.source(TABLE).deleteOne(new Document("_id", 1L));
            fixture.source(TABLE).insertOne(row(3, "while-paused"));
            fixture.applyPipeline(false);
            var boundary = await().atMost(BOUND).until(fixture::provedSharedBoundary, java.util.Objects::nonNull);
            fixture.command("resume");

            await().atMost(BOUND).untilAsserted(() -> {
                assertThat(target.find(new Document("_id", 1L)).first()).isNull();
                assertThat(target.find(new Document("_id", 2L)).first()).containsEntry("payload", "confirmed");
                assertThat(target.find(new Document("_id", 3L)).first()).containsEntry("payload", "while-paused");
                var direct = channel.find(locator).first();
                assertThat(direct).isNotNull();
                assertThat(direct.get("current", Document.class).getLong("settledThrough")).isPositive();
                assertThat(generations.find(new Document("_id", PIPELINE)).first().get("stateGeneration"))
                        .isEqualTo(original.get("stateGeneration")).isNotNull();
            });
            assertThat(fixture.sharedCursor(boundary.chain(), boundary.consumer())).isEqualTo(boundary.cursor());
        });
    }

    private void withApp(String label, Set<String> tables, Verification verification) throws Exception {
        var binding = NativeAppStorage.createOnPremWithAdmin(MONGO, label, "admin", "fixture-srs-password");
        String publishedJar = System.getProperty("tapstate.pdk.it.mongodb-jar");
        Path original = publishedJar == null ? CloudConnectorTestInputs.seedDirectory().resolve("mongodb-connector.jar")
                : Path.of(publishedJar);
        assertThat(HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(original))))
                .isEqualTo(CONNECTOR_SHA256);
        try (MongoClient mongo = MongoClients.create(binding.configurationUri());
                var app = new SpringApplicationBuilder(Bootstrap.class).environment(CloudFixtureEnvironment.isolated()).run(
                        "--server.address=127.0.0.1", "--server.port=0", "--logging.level.root=ERROR",
                        "--tapstate.store.mongo.uri=" + binding.configurationUri(), "--tapstate.hz.member-port=0",
                        "--tapstate.hz.jet.cooperative-thread-count=2", "--tapstate.connectors.seed-dir=" + work.resolve("no-seeds"),
                        "--tapstate.connectors.plugins-dir=" + work.resolve("plugins"),
                        "--tapstate.connectors.drop-dir=" + work.resolve("no-drops"),
                        "--tapstate.control.auth.jwt-secret=srs-module-fixture-signing-key")) {
            NativeAppStorage.awaitBusiness(app);
            var child = NativeAppStorage.business(app);
            try (var jar = Files.newInputStream(original)) {
                child.getBean(LocalConnectorRuntime.class).artifacts().install(jar, Origin.UPLOAD, "mongodb", null);
            }

            String sourceDatabase = binding.masterDatabase() + "_source";
            var source = mongo.getDatabase(sourceDatabase);
            for (String table : tables) source.getCollection(table).insertOne(row(1, table));

            var token = child.getBean(TokenService.class).create(Scope.WRITE);
            var http = RestClient.builder().baseUrl("http://127.0.0.1:"
                    + ((WebServerApplicationContext) app).getWebServer().getPort())
                    .defaultHeader("Authorization", "Bearer " + token).build();
            var fixture = new Fixture(http, source, mongo.getDatabase(binding.masterDatabase()),
                    mongo.getDatabase(binding.cacheDatabase()), mongo.getDatabase(binding.configurationDatabase()), tables);
            fixture.applySources();
            verification.run(fixture);
        }
    }

    private static Document row(long id, String value) {
        return new Document("_id", id).append("payload", value).append("obsolete", "retire");
    }

    private static long number(Map<?, ?> value, String field) {
        return ((Number) value.get(field)).longValue();
    }

    private interface Verification {
        void run(Fixture fixture) throws Exception;
    }

    private record PausedBoundary(String chain, String consumer, Document cursor) {}

    private record Fixture(RestClient http, MongoDatabase source, MongoDatabase target, MongoDatabase cache,
            MongoDatabase configuration, Set<String> tables) {

        MongoCollection<Document> source(String table) { return source.getCollection(table); }

        Map<String, Object> get(String path) {
            return http.get().uri(path).retrieve().body(new ParameterizedTypeReference<>() {});
        }

        void post(String path, Map<String, ?> body) {
            http.post().uri(path).contentType(MediaType.APPLICATION_JSON).body(body).retrieve().toBodilessEntity();
        }

        void updateReplica(String table, String capture) {
            http.put().uri(SOURCE_PATH + "/replicas/" + table + "?capture=" + capture)
                    .contentType(MediaType.APPLICATION_JSON).body(Map.of("enabled", true)).retrieve().toBodilessEntity();
        }

        Map<?, ?> ready(String table, String capture) {
            String path = SOURCE_PATH + "/replicas/" + table + "?capture=" + capture;
            await().atMost(BOUND).untilAsserted(() -> assertThat(get(path)).containsEntry("state", "READY"));
            return get(path);
        }

        void command(String command) { post("/api/pipelines/" + PIPELINE + ":" + command, Map.of()); }

        PausedBoundary provedSharedBoundary() {
            var membership = SystemCollections.SRS_CONSUMERS.on(cache)
                    .find(new Document("pipelineId", PIPELINE).append("sourceId", "input").append("detached", false))
                    .first();
            if (membership == null) return null;
            String chain = membership.get("_id", Document.class).getString("chain");
            String consumer = SrsConsumerId.of(PIPELINE, "input").value();
            var cursor = sharedCursor(chain, consumer);
            if (cursor == null) return null;
            var progress = cursor.get("progress", Document.class);
            var acknowledged = progress == null ? null : progress.get("sinkAcked", Document.class);
            if (acknowledged == null || acknowledged.getString("token") == null) return null;
            long sequence = cursor.getList("ringDoneThrough", Document.class, List.of()).stream()
                    .filter(position -> TABLE.equals(position.getString("table")))
                    .mapToLong(position -> position.getLong("sequence")).findFirst().orElse(-1L);
            var indexed = SystemCollections.SRS_BATCH_CHECKPOINTS.on(cache)
                    .find(new Document("chain", chain).append("token", acknowledged.getString("token"))
                            .append("tables", new Document("$elemMatch", new Document("table", TABLE)
                                    .append("sequence", sequence))))
                    .first();
            return indexed == null ? null : new PausedBoundary(chain, consumer, cursor);
        }

        Document sharedCursor(String chain, String consumer) {
            return SystemCollections.CACHE_SRS_CONSUMER_OFFSETS.on(cache)
                    .find(new Document("_id.chain", chain).append("_id.consumer", consumer)).first();
        }

        void applyPipeline(boolean shared) {
            String document = """
                    version: tapstate/v1
                    kind: pipeline
                    id: %s
                    source: [ { id: input, srs: %s } ]
                    settings: { read_mode: snapshot_and_cdc }
                    serve:
                      from: orders
                      sync:
                        - source: srs_output
                          on_full_load: clear
                    """.formatted(PIPELINE, shared);
            var drafts = new java.util.ArrayList<>(sourceDrafts());
            drafts.add(Map.of("source", PIPELINE + ".tap.yml", "content", document));
            post("/api/artifacts:apply", Map.of("drafts", drafts));
        }

        void applySources() {
            post("/api/artifacts:apply", Map.of("drafts", sourceDrafts()));
            post("/api/connections:discover-schema", Map.of("id", "input", "connectorId", "mongodb",
                    "settings", Map.of("uri", MONGO.getReplicaSetUrl(source.getName()), "database", source.getName())));
        }

        private List<Map<String, String>> sourceDrafts() {
            String input = """
                    version: tapstate/v1
                    kind: source
                    id: input
                    connector: mongodb
                    config: { uri: "%s", database: "%s" }
                    mode: cdc
                    srs: { enabled: true, retention: 3d }
                    tables: [%s]
                    """.formatted(MONGO.getReplicaSetUrl(source.getName()), source.getName(),
                            String.join(", ", tables.stream().sorted().toList()));
            String output = """
                    version: tapstate/v1
                    kind: source
                    id: srs_output
                    connector: mongodb
                    config: { uri: "%s", database: "%s" }
                    """.formatted(MONGO.getReplicaSetUrl(target.getName()), target.getName());
            return List.of(Map.of("source", "input.tap.yml", "content", input),
                    Map.of("source", "srs_output.tap.yml", "content", output));
        }
    }
}
