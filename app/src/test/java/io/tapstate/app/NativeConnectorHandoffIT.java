package io.tapstate.app;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.tapstate.control.core.Scope;
import io.tapstate.control.core.TokenService;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.PipelineSourceConfig;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.model.canonical.SourceCaptureIdentity;
import io.tapstate.spi.store.DiscoveredSourceModel;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceModel;
import io.tapstate.spi.store.SourceTable;
import io.tapstate.core.common.TapstateType;
import io.tapstate.spi.store.ConnectorArtifactMetadata.Origin;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.StorePort;
import io.tapstate.testsupport.RequiresDocker;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.client.RestClient;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.jar.Attributes;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.jar.JarOutputStream;
import java.util.jar.Manifest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@RequiresDocker
class NativeConnectorHandoffIT {
    @Container
    private static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:7.0"))
            .withCommand("--replSet", "docker-rs", "--bind_ip_all", "--wiredTigerCacheSizeGB", "0.25");

    @TempDir
    Path work;

    @ParameterizedTest(name = "SRS enabled: {0}")
    @ValueSource(booleans = {true, false})
    @Timeout(180)
    void retainedRestartMovesOnlyTheStoppedReaderAndDeliversItsMissedChange(boolean shared) throws Exception {
        var storage = NativeAppStorage.createOnPremWithAdmin(MONGO, "handoff", "admin", "fixture-handoff-password");
        String fixture = System.getProperty("tapstate.pdk.it.mongodb-jar");
        Path original = fixture == null ? CloudConnectorTestInputs.seedDirectory().resolve("mongodb-connector.jar")
                : Path.of(fixture);
        Path replacement = withNewVersion(original);
        try (var mongo = MongoClients.create(storage.configurationUri());
                var app = new SpringApplicationBuilder(Bootstrap.class).environment(CloudFixtureEnvironment.isolated()).run(
                        "--server.address=127.0.0.1", "--server.port=0", "--logging.level.root=ERROR",
                        "--tapstate.store.mongo.uri=" + storage.configurationUri(), "--tapstate.hz.member-port=0",
                        "--tapstate.hz.jet.cooperative-thread-count=2", "--tapstate.connectors.seed-dir=" + work.resolve("no-seeds"),
                        "--tapstate.connectors.plugins-dir=" + work.resolve("plugins"),
                        "--tapstate.connectors.drop-dir=" + work.resolve("no-drops"),
                        "--tapstate.control.auth.jwt-secret=handoff-fixture-signing-key")) {
            NativeAppStorage.awaitBusiness(app);
            var child = NativeAppStorage.business(app);
            var connector = child.getBean(LocalConnectorRuntime.class).artifacts();
            String oldHash;
            try (var bytes = Files.newInputStream(original)) {
                oldHash = connector.install(bytes, Origin.UPLOAD, "mongodb", null).registration().contentHash();
            }
            String sourceDb = storage.masterDatabase() + "_source";
            String secondTargetDb = storage.masterDatabase() + "_other";
            var source = mongo.getDatabase(sourceDb).getCollection("orders");
            var first = mongo.getDatabase(storage.masterDatabase()).getCollection("orders");
            var second = mongo.getDatabase(secondTargetDb).getCollection("orders");
            var cache = mongo.getDatabase(storage.cacheDatabase());
            var config = mongo.getDatabase(storage.configurationDatabase());
            source.insertOne(row(1, "snapshot"));
            defineReaders(child.getBean(StorePort.class), sourceDb, secondTargetDb, shared);

            var token = child.getBean(TokenService.class).create(Scope.WRITE);
            var http = RestClient.builder().baseUrl("http://127.0.0.1:"
                    + ((WebServerApplicationContext) app).getWebServer().getPort())
                    .defaultHeader("Authorization", "Bearer " + token).build();

            command(http, "reader_a", "start", Map.of());
            try {
                assertDelivered(first, 1, "snapshot");
            } catch (org.awaitility.core.ConditionTimeoutException timeout) {
                var status = http.get().uri("/api/pipelines/reader_a/status").retrieve().body(Map.class);
                throw new AssertionError("Initial reader_a snapshot did not arrive; shared=" + shared
                        + ", sourceRows=" + source.countDocuments() + ", targetRows=" + first.countDocuments()
                        + ", status=" + status, timeout);
            }
            command(http, "reader_b", "start", Map.of());
            assertDelivered(second, 1, "snapshot");
            String oldChain = shared ? chain(cache, "reader_b") : null;
            if (shared) assertThat(chain(cache, "reader_a")).isEqualTo(oldChain);
            long unchangedExecution = execution(cache, "reader_b");

            String newHash;
            try (var bytes = Files.newInputStream(replacement)) {
                newHash = connector.install(bytes, Origin.UPLOAD, "mongodb", null).registration().contentHash();
                assertThat(newHash).isNotEqualTo(oldHash);
                assertThat(connector.resolve("mongodb").contentHash()).isEqualTo(newHash);
            }
            source.insertOne(row(2, "both-original-readers"));
            assertDelivered(first, 2, "both-original-readers");
            assertDelivered(second, 2, "both-original-readers");
            if (shared) assertThat(chain(cache, "reader_a")).isEqualTo(oldChain);

            command(http, "reader_a", "stop", Map.of("purgeState", false));
            await().atMost(Duration.ofSeconds(45)).untilAsserted(() ->
                    assertThat(http.get().uri("/api/pipelines/reader_a/status").retrieve().body(Map.class))
                            .containsEntry("state", "STOPPED"));
            first.insertOne(row(99, "existing-target-state"));
            source.insertOne(row(3, "while-a-stopped"));
            assertDelivered(second, 3, "while-a-stopped");
            assertThat(first.find(new Document("_id", 3L)).first()).isNull();

            command(http, "reader_a", "start", Map.of());
            assertDelivered(first, 3, "while-a-stopped");
            assertThat(first.find(new Document("_id", 99L)).first()).containsEntry("payload", "existing-target-state");
            await().atMost(Duration.ofSeconds(45)).untilAsserted(() -> {
                if (shared) {
                    assertThat(chain(cache, "reader_a")).isEqualTo(oldChain);
                    assertThat(effectiveBindings(config, "reader_a")).extracting(
                            node -> node.getString("purpose"), node -> node.getString("sha256"))
                            .containsExactlyInAnyOrder(org.assertj.core.api.Assertions.tuple("CAPTURE", oldHash),
                                    org.assertj.core.api.Assertions.tuple("SYNC", newHash));
                } else {
                    assertThat(effectiveHashes(config, "reader_a")).containsOnly(newHash);
                }
            });
            if (shared) assertThat(chain(cache, "reader_b")).isEqualTo(oldChain);
            else assertThat(cache.getCollection("srs_consumers").countDocuments()).isZero();
            assertThat(effectiveHashes(config, "reader_b")).containsOnly(oldHash);
            assertThat(execution(cache, "reader_b")).isEqualTo(unchangedExecution);
        }
    }

    @Test
    @Timeout(180)
    void clearingStopAndDeleteConvergeWhenStartupFailsBeforeSrsConsumerRegistration() throws Exception {
        var storage = NativeAppStorage.createOnPremWithAdmin(MONGO, "preconsumer", "admin", "fixture-handoff-password");
        String fixture = System.getProperty("tapstate.pdk.it.mongodb-jar");
        Path original = fixture == null ? CloudConnectorTestInputs.seedDirectory().resolve("mongodb-connector.jar")
                : Path.of(fixture);
        try (var mongo = MongoClients.create(storage.configurationUri());
                var app = new SpringApplicationBuilder(Bootstrap.class).environment(CloudFixtureEnvironment.isolated()).run(
                        "--server.address=127.0.0.1", "--server.port=0", "--logging.level.root=ERROR",
                        "--tapstate.store.mongo.uri=" + storage.configurationUri(), "--tapstate.hz.member-port=0",
                        "--tapstate.hz.jet.cooperative-thread-count=2", "--tapstate.connectors.seed-dir=" + work.resolve("no-seeds"),
                        "--tapstate.connectors.plugins-dir=" + work.resolve("plugins"),
                        "--tapstate.connectors.drop-dir=" + work.resolve("no-drops"),
                        "--tapstate.control.auth.jwt-secret=handoff-fixture-signing-key")) {
            NativeAppStorage.awaitBusiness(app);
            var child = NativeAppStorage.business(app);
            var connector = child.getBean(LocalConnectorRuntime.class).artifacts();
            String hash;
            try (var bytes = Files.newInputStream(original)) {
                hash = connector.install(bytes, Origin.UPLOAD, "mongodb", null).registration().contentHash();
            }
            String version = connector.artifactVersion("mongodb", hash).orElseThrow();
            var store = child.getBean(StorePort.class);
            var cache = mongo.getDatabase(storage.cacheDatabase());
            var config = mongo.getDatabase(storage.configurationDatabase());

            var failedPreConsumer = defineSharedPipeline(store, storage.masterDatabase() + "_src_pre",
                    "input_pre", "pre_consumer_fail");
            var failedStaleHandoff = defineSharedPipeline(store, storage.masterDatabase() + "_src_stale",
                    "input_stale", "stale_handoff_fail");

            // Fail shared capture issuance before any current-incarnation capture, chain or consumer exists,
            // while connectorBindings.handoff is already PREPARED with the candidate shared chain.
            blockCaptureFirstIssuance(config, storage.clusterId(), failedPreConsumer.captureId());
            blockCaptureFirstIssuance(config, storage.clusterId(), failedStaleHandoff.captureId());

            var token = child.getBean(TokenService.class).create(Scope.WRITE);
            var http = RestClient.builder().baseUrl("http://127.0.0.1:"
                    + ((WebServerApplicationContext) app).getWebServer().getPort())
                    .defaultHeader("Authorization", "Bearer " + token).build();

            command(http, failedPreConsumer.pipeline().id(), "start", Map.of());
            awaitCapturePreparationFailure(http, failedPreConsumer.pipeline().id());
            assertThat(cache.getCollection("srs_chains").countDocuments()).isZero();
            assertThat(cache.getCollection("srs_consumers").countDocuments()).isZero();
            assertThat(connectorBindings(config, failedPreConsumer.pipeline().id()))
                    .isNotNull()
                    .extracting(bindings -> bindings.get("handoff"))
                    .isNull();

            command(http, failedPreConsumer.pipeline().id(), "stop", Map.of("purgeState", true));
            awaitClearedStop(http, failedPreConsumer.pipeline().id());
            assertThat(connectorHandoff(config, failedPreConsumer.pipeline().id())).isNull();
            deletePipeline(http, failedPreConsumer.pipeline());

            // Also verify recovery when a pre-existing stale PREPARED handoff survived a failed start.
            command(http, failedStaleHandoff.pipeline().id(), "start", Map.of());
            awaitCapturePreparationFailure(http, failedStaleHandoff.pipeline().id());
            assertThat(cache.getCollection("srs_chains").countDocuments()).isZero();
            assertThat(cache.getCollection("srs_consumers").countDocuments()).isZero();
            restoreStalePreparedHandoff(config, failedStaleHandoff, version, hash);
            assertThat(connectorHandoff(config, failedStaleHandoff.pipeline().id())).isNotNull();

            command(http, failedStaleHandoff.pipeline().id(), "stop", Map.of("purgeState", true));
            awaitClearedStop(http, failedStaleHandoff.pipeline().id());
            assertThat(connectorHandoff(config, failedStaleHandoff.pipeline().id())).isNull();
            deletePipeline(http, failedStaleHandoff.pipeline());
        }
    }

    private record DefinedSharedPipeline(PipelineResource pipeline, SourceResource source,
            String chainId, String captureId) {}

    private static DefinedSharedPipeline defineSharedPipeline(StorePort store, String sourceDb,
            String sourceId, String pipelineId) {
        var parser = new DslParser();
        var source = (SourceResource) parser.parse("""
                version: tapstate/v1
                kind: source
                id: %s
                connector: mongodb
                config: { isUri: true, uri: "%s" }
                mode: cdc
                tables: [ orders ]
                """.formatted(sourceId, MONGO.getReplicaSetUrl(sourceDb)));
        store.artifacts().save(source);
        var fields = List.of(new SourceField("_id", "long", TapstateType.INT64),
                new SourceField("payload", "string", TapstateType.STRING));
        store.schemas().save(new DiscoveredSourceModel(sourceId, "mongodb", System.currentTimeMillis(),
                new SourceModel(List.of(new SourceTable("orders", fields, List.of("_id"), List.of())))));
        var pipeline = (PipelineResource) parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: [ { id: %s, srs: true } ]
                settings: { read_mode: snapshot_and_cdc }
                serve:
                  from: orders
                  sync:
                    - source: views
                      on_full_load: clear
                """.formatted(pipelineId, sourceId));
        store.artifacts().save(pipeline);
        String chain = PipelineSourceConfig.chain(pipeline, source);
        return new DefinedSharedPipeline(pipeline, source, chain, SourceCaptureIdentity.sharedCapture(chain));
    }

    private static void blockCaptureFirstIssuance(MongoDatabase config, String clusterId, String captureId) {
        var bytes = java.nio.ByteBuffer.allocate(Math.multiplyExact(captureId.length(), 2));
        for (int i = 0; i < captureId.length(); i++) bytes.putChar(captureId.charAt(i));
        String encoded = java.util.Base64.getUrlEncoder().withoutPadding().encodeToString(bytes.array());
        config.getCollection("capture_preparations").insertOne(new Document("_id",
                new Document("clusterId", clusterId).append("bindingVersion", 1L)
                        .append("cacheIncarnation", "prior-incarnation").append("capture", encoded))
                .append("formatVersion", 99));
    }

    private static void awaitCapturePreparationFailure(RestClient http, String pipelineId) {
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            var status = http.get().uri("/api/pipelines/{id}/status", pipelineId).retrieve().body(Map.class);
            assertThat(status).containsEntry("state", "FAILED");
            assertThat(status.get("failure")).isInstanceOfSatisfying(Map.class, failure -> {
                assertThat(failure).containsEntry("code", IoError.DOCUMENT_UNREADABLE.code());
                assertThat(failure.get("params")).isInstanceOfSatisfying(Map.class, params ->
                        assertThat(params)
                                .containsEntry("id", "capture-preparation")
                                .containsEntry("field", "original-facts"));
            });
        });
    }

    private static void awaitClearedStop(RestClient http, String pipelineId) {
        try {
            await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                var status = http.get().uri("/api/pipelines/{id}/status", pipelineId).retrieve().body(Map.class);
                assertThat(status)
                        .containsEntry("state", "STOPPED")
                        .containsEntry("displayState", "STOPPED")
                        .containsEntry("stopState", "CLEARED")
                        .doesNotContainKey("failure");
            });
        } catch (org.awaitility.core.ConditionTimeoutException timeout) {
            var status = http.get().uri("/api/pipelines/{id}/status", pipelineId).retrieve().body(Map.class);
            throw new AssertionError("Clearing stop did not converge for " + pipelineId + "; status=" + status, timeout);
        }
    }

    private static void deletePipeline(RestClient http, PipelineResource pipeline) {
        var response = http.delete().uri("/api/pipelines/{id}", pipeline.id())
                .header(HttpHeaders.IF_MATCH, "\"" + CanonicalHash.of(pipeline) + "\"")
                .header("If-Draft-Match", "\"none\"")
                .retrieve().toBodilessEntity();
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);
    }

    private static Document connectorBindings(MongoDatabase config, String pipelineId) {
        var generation = config.getCollection("operator_generations").find(new Document("_id", pipelineId)).first();
        assertThat(generation).isNotNull();
        return generation.get("connectorBindings", Document.class);
    }

    private static Object connectorHandoff(MongoDatabase config, String pipelineId) {
        var bindings = connectorBindings(config, pipelineId);
        return bindings == null ? null : bindings.get("handoff");
    }

    private static void restoreStalePreparedHandoff(MongoDatabase config, DefinedSharedPipeline defined,
            String version, String sha256) {
        String pipelineId = defined.pipeline().id();
        var generation = config.getCollection("operator_generations").find(new Document("_id", pipelineId)).first();
        assertThat(generation).isNotNull();
        var bindings = generation.get("connectorBindings", Document.class);
        assertThat(bindings).isNotNull();
        var notes = new Document("bindingVersion", 1L)
                .append("namespace", "pdk.chain." + defined.chainId())
                .append("kind", "CHAIN")
                .append("ownerId", defined.chainId())
                .append("stateGeneration", 0L)
                .append("generation", 1L);
        var candidate = new Document("nodeId", defined.source().id())
                .append("purpose", "CAPTURE")
                .append("connectorId", "mongodb")
                .append("version", version)
                .append("sha256", sha256)
                .append("notes", notes)
                .append("captureId", defined.captureId())
                .append("chainId", defined.chainId())
                .append("baseSharedChain", defined.chainId());
        var handoff = new Document("intentRevision", 1L)
                .append("phase", "PREPARED")
                .append("candidates", List.of(candidate))
                .append("previous", List.of());
        config.getCollection("operator_generations").updateOne(
                new Document("_id", pipelineId),
                new Document("$set", new Document("connectorBindings.handoff", handoff)));
    }

    private static void defineReaders(StorePort store, String sourceDb, String targetDb, boolean shared) {
        var parser = new DslParser();
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: input
                connector: mongodb
                config: { isUri: true, uri: "%s" }
                mode: cdc
                tables: [ orders ]
                """.formatted(MONGO.getReplicaSetUrl(sourceDb))));
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: target_b
                connector: mongodb
                config: { isUri: true, uri: "%s" }
                """.formatted(MONGO.getReplicaSetUrl(targetDb))));
        var fields = List.of(new SourceField("_id", "long", TapstateType.INT64),
                new SourceField("payload", "string", TapstateType.STRING));
        store.schemas().save(new DiscoveredSourceModel("input", "mongodb", System.currentTimeMillis(),
                new SourceModel(List.of(new SourceTable("orders", fields, List.of("_id"), List.of())))));
        for (var entry : Map.of("reader_a", "views", "reader_b", "target_b").entrySet()) {
            store.artifacts().save(parser.parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: %s
                    source: [ { id: input, srs: %s } ]
                    settings: { read_mode: snapshot_and_cdc }
                    serve:
                      from: orders
                      sync:
                        - source: %s
                          on_full_load: clear
                    """.formatted(entry.getKey(), shared, entry.getValue())));
        }
    }

    private static void command(RestClient http, String pipeline, String command, Map<String, ?> body) {
        http.post().uri("/api/pipelines/{pipeline}:{command}", pipeline, command)
                .contentType(MediaType.APPLICATION_JSON).body(body).retrieve().toBodilessEntity();
    }

    private static String chain(MongoDatabase cache, String reader) {
        var members = cache.getCollection("srs_consumers")
                .find(new Document("pipelineId", reader).append("sourceId", "input").append("detached", false))
                .into(new java.util.ArrayList<>());
        assertThat(members).hasSize(1);
        return members.getFirst().get("_id", Document.class).getString("chain");
    }

    private static List<String> effectiveHashes(MongoDatabase config, String reader) {
        return effectiveBindings(config, reader).stream().map(node -> node.getString("sha256")).toList();
    }

    private static List<Document> effectiveBindings(MongoDatabase config, String reader) {
        var generation = config.getCollection("operator_generations").find(new Document("_id", reader)).first();
        assertThat(generation).isNotNull();
        var bindings = generation.get("connectorBindings", Document.class);
        assertThat(bindings).isNotNull();
        var effective = bindings.getList("effective", Document.class);
        assertThat(effective).hasSize(2);
        return effective;
    }

    private static long execution(MongoDatabase cache, String reader) {
        var workload = cache.getCollection("workload_claims")
                .find(new Document("resourceType", "PIPELINE_ACTUATION").append("resourceId", reader)).first();
        assertThat(workload).isNotNull();
        return workload.getLong("executionGeneration");
    }

    private static Document row(long id, String payload) {
        return new Document("_id", id).append("payload", payload);
    }

    private static void assertDelivered(MongoCollection<Document> target, long id, String payload) {
        await().atMost(Duration.ofSeconds(45)).untilAsserted(() ->
                assertThat(target.find(new Document("_id", id)).first()).containsEntry("payload", payload));
    }

    // Alter only the test artifact identity. Actual inter-release compatibility is tested with released JARs.
    private Path withNewVersion(Path base) throws IOException {
        Path output = work.resolve("replacement.jar");
        try (var original = new JarFile(base.toFile())) {
            var manifest = new Manifest(original.getManifest());
            manifest.getMainAttributes().put(Attributes.Name.IMPLEMENTATION_VERSION, "9999.0");
            try (var next = new JarOutputStream(Files.newOutputStream(output), manifest)) {
                for (var entry : java.util.Collections.list(original.entries())) {
                    if (entry.getName().equals(JarFile.MANIFEST_NAME) || entry.isDirectory()) continue;
                    next.putNextEntry(new JarEntry(entry.getName()));
                    try (var bytes = original.getInputStream(entry)) {
                        bytes.transferTo(next);
                    }
                    next.closeEntry();
                }
            }
        }
        return output;
    }
}
