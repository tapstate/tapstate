package io.tapstate.e2e;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.PipelineSourceConfig;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.canonical.SourceCaptureIdentity;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelinePreparation;
import io.tapstate.testsupport.DockerGate;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;

/** The declarative harness cannot stage a rejected first intent before runtime preparation. */
class FirstClearingStopIT {
    private static final String PIPELINE = "first_clear";
    private static final String TABLE = "orders";
    private static final String CONNECTOR = E2eConnectorJar.BROWSABLE_CONNECTOR_ID;

    private record RejectedFirstStart(Path plugins, EndpointAddress target, byte[] jar, PipelineIntentScope scope) {}

    @Test
    void aClearingStopAfterARejectedFirstStartAllowsTheNextStart(@TempDir Path directory) throws Exception {
        DockerGate.require();
        try (var storage = PreparedNativeStore.create()) {
            var rejected = rejectFirstStart(storage, directory);
            try (var stopping = Tiers.IN_PROCESS.launch(storage, rejected.plugins())) {
                var control = login(storage, stopping);
                assertThat(control.pipelineStatus(PIPELINE).get("failure")).isInstanceOf(Map.class);
                control.stop(PIPELINE, true);
                Await.until("the production Stop worker to confirm the clear",
                        () -> "CLEARED".equals(control.pipelineStatus(PIPELINE).get("stopState")),
                        () -> control.pipelineStatus(PIPELINE).toString());
                assertCleared(control);
            }
            try (var restarted = Tiers.IN_PROCESS.launch(storage, rejected.plugins()); var mongo = MongoClients.create(storage.cacheUri())) {
                var control = login(storage, restarted);
                assertCleared(control);
                var cache = mongo.getDatabase(storage.cacheDatabase());
                assertThat(SystemCollections.CACHE_PIPELINE_STATE.on(cache).find(new Document("_id", PIPELINE)).first()).isNull();
                assertThat(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(cache).find(
                        new Document("_id.resourceId", PIPELINE).append("_id.resourceType", "PIPELINE_ACTUATION")).first()).isNull();
                control.registerConnector(CONNECTOR, rejected.jar());
                control.lifecycle(PIPELINE, LifecycleVerb.START);
                var files = new FileEndpoints();
                Await.until("the first real run to deliver the source row", () -> {
                    var status = control.pipelineStatus(PIPELINE);
                    if ("FAILED".equals(status.get("displayState"))) throw new AssertionError(status.toString());
                    return files.count(rejected.target(), TABLE) == 1;
                },
                        () -> control.pipelineStatus(PIPELINE).toString());
            }
        }
    }

    @Test
    void aRetainedObservationAloneLeavesTheFirstClearUnproven(@TempDir Path directory) throws Exception {
        DockerGate.require();
        try (var storage = PreparedNativeStore.create(); var mongo = MongoClients.create(storage.cacheUri());
                var configuration = openConfiguration(storage)) {
            var rejected = rejectFirstStart(storage, directory);
            var scope = rejected.scope();
            assertThat(scope.stateGeneration()).isEqualTo(1L);
            var scopeKey = new Document("clusterId", scope.clusterId()).append("bindingVersion", scope.bindingVersion())
                    .append("cacheIncarnation", scope.cacheIncarnation()).append("pipelineId", scope.pipelineId())
                    .append("stateGeneration", scope.stateGeneration());
            var key = new Document("scope", scopeKey).append("epoch", 1L).append("claimGeneration", 1L)
                    .append("executionGeneration", 1L).append("topologyRevision", 1L)
                    .append("node", "retained-node").append("boot", "retained-boot");
            var observation = new Document("_id", key).append("pipelineId", PIPELINE).append("state", "RUNNING")
                    .append("metrics", new Document()).append("snapshot", new Document())
                    .append("positions", new Document()).append("facts", List.of());
            var cache = mongo.getDatabase(storage.cacheDatabase());
            var observations = SystemCollections.CACHE_PIPELINE_OBSERVATION.on(cache);
            observations.insertOne(observation);

            try (var stopping = Tiers.IN_PROCESS.launch(storage, rejected.plugins())) {
                var control = login(storage, stopping);
                control.stop(PIPELINE, true);
                String code = IoError.PIPELINE_CLEAR_UNPROVEN.code();
                var status = Await.answered("the first clearing Stop to settle", () -> {
                    var current = control.pipelineStatus(PIPELINE);
                    return "CLEARED".equals(current.get("stopState"))
                            || current.get("failure") instanceof Map<?, ?> failure && code.equals(failure.get("code"))
                            ? java.util.Optional.of(current) : java.util.Optional.empty();
                });
                assertThat(status).containsEntry("displayState", "FAILED")
                        .extractingByKey("failure").isInstanceOfSatisfying(Map.class,
                                failure -> assertThat(failure).containsEntry("code", code));
                assertThat(configuration.intents().load(PIPELINE).orElseThrow().desired().purgeState()).isTrue();
                assertThat(observations.find(new Document("_id", key)).first()).isEqualTo(observation);
            }
        }
    }

    @Test
    void aClearingStopAfterAPreConsumerSharedStartupFailureAllowsDeletion(@TempDir Path directory) throws Exception {
        DockerGate.require();
        var source = EndpointAddress.uri(Files.createDirectory(directory.resolve("shared-source")).toString());
        var target = EndpointAddress.uri(Files.createDirectory(directory.resolve("shared-target")).toString());
        new FileEndpoints().seed(source, TABLE, SeedRows.generated(1));
        String sharedConnector = E2eConnectorJar.CONNECTOR_ID;
        byte[] jar = Files.readAllBytes(E2eConnectorJar.buildInto(directory));
        var plugins = Files.createDirectory(directory.resolve("shared-plugins"));
        String sourceYaml = sourceDefinition("shared_pre_source", sharedConnector, source)
                + "mode: cdc\ntables: [orders]\n";
        String targetYaml = sourceDefinition("shared_pre_target", sharedConnector, target);
        String pipelineYaml = """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: [ { id: shared_pre_source, srs: true } ]
                settings: { read_mode: snapshot_and_cdc }
                serve:
                  from: orders
                  sync:
                    - source: shared_pre_target
                """.formatted(PIPELINE);
        var parser = new DslParser();
        String chain = PipelineSourceConfig.chain(
                (PipelineResource) parser.parse(pipelineYaml),
                (SourceResource) parser.parse(sourceYaml));
        String captureId = SourceCaptureIdentity.sharedCapture(chain);

        try (var storage = PreparedNativeStore.create();
                var mongo = MongoClients.create(storage.configurationUri());
                var server = Tiers.IN_PROCESS.launch(storage, plugins)) {
            var control = login(storage, server);
            control.registerConnector(sharedConnector, jar);
            control.discoverSchema("shared_pre_source", sharedConnector, source.settings());
            control.apply(Map.of(
                    "shared_pre_source.tap.yml", sourceYaml,
                    "shared_pre_target.tap.yml", targetYaml,
                    PIPELINE + ".tap.yml", pipelineYaml));

            // Fail shared capture issuance before any current-incarnation capture, chain or consumer exists,
            // while connectorBindings.handoff is already PREPARED with the candidate shared chain.
            var bytes = ByteBuffer.allocate(Math.multiplyExact(captureId.length(), 2));
            for (int i = 0; i < captureId.length(); i++) bytes.putChar(captureId.charAt(i));
            String encodedCapture = Base64.getUrlEncoder().withoutPadding().encodeToString(bytes.array());
            var config = mongo.getDatabase(storage.configurationDatabase());
            config.getCollection("capture_preparations").insertOne(
                    new Document("_id", new Document("clusterId", storage.clusterId())
                            .append("bindingVersion", 1L)
                            .append("cacheIncarnation", "prior-incarnation")
                            .append("capture", encodedCapture))
                            .append("formatVersion", 99));

            control.lifecycle(PIPELINE, LifecycleVerb.START);
            Await.until("the shared pipeline startup to enter FAILED before consumer registration",
                    () -> "FAILED".equals(control.pipelineStatus(PIPELINE).get("state")),
                    () -> control.pipelineStatus(PIPELINE).toString());

            var failedStatus = control.pipelineStatus(PIPELINE);
            assertThat(failedStatus.get("failure")).isInstanceOfSatisfying(Map.class, failure -> {
                assertThat(failure).containsEntry("code", IoError.DOCUMENT_UNREADABLE.code());
                assertThat(failure.get("params")).isInstanceOfSatisfying(Map.class, params ->
                        assertThat(params)
                                .containsEntry("id", "capture-preparation")
                                .containsEntry("field", "original-facts"));
            });
            assertThat(connectorBindings(config, PIPELINE))
                    .isNotNull()
                    .extracting(bindings -> bindings.get("handoff"))
                    .isNull();

            var cache = mongo.getDatabase(storage.cacheDatabase());
            assertThat(SystemCollections.SRS_CHAINS.on(cache).countDocuments()).isZero();
            assertThat(SystemCollections.SRS_CONSUMERS.on(cache).countDocuments()).isZero();

            control.stop(PIPELINE, true);
            Await.until("the clearing stop to settle to STOPPED/CLEARED", Duration.ofSeconds(20),
                    () -> {
                        var status = control.pipelineStatus(PIPELINE);
                        return "STOPPED".equals(status.get("state"))
                                && "STOPPED".equals(status.get("displayState"))
                                && "CLEARED".equals(status.get("stopState"))
                                && !status.containsKey("failure");
                    },
                    () -> control.pipelineStatus(PIPELINE).toString());
            assertCleared(control);
            assertThat(connectorHandoff(config, PIPELINE)).isNull();
            control.deleteArtifact(PIPELINE, control.contentHash(PIPELINE));
            assertThat(control.artifact(PIPELINE)).isEmpty();
        }
    }

    private static RejectedFirstStart rejectFirstStart(PreparedNativeStore storage, Path directory) throws Exception {
        var source = EndpointAddress.uri(Files.createDirectory(directory.resolve("source")).toString());
        var target = EndpointAddress.uri(Files.createDirectory(directory.resolve("target")).toString());
        new FileEndpoints().seed(source, TABLE, SeedRows.generated(1));
        byte[] jar = Files.readAllBytes(E2eConnectorJar.buildInto(directory, CONNECTOR));
        var plugins = Files.createDirectory(directory.resolve("plugins"));
        try (var authoring = InProcessServer.startPrepared(storage,
                List.of("--" + ServerHandle.PLUGINS_DIRECTORY_SETTING + "=" + plugins))) {
            var control = login(storage, authoring);
            control.registerConnector(CONNECTOR, jar);
            control.discoverSchema("clear_source", CONNECTOR, source.settings());
            control.apply(Map.of("clear_source.tap.yml", sourceDefinition("clear_source", CONNECTOR, source)
                            + "mode: snapshot\ntables: [orders]\n",
                    "clear_target.tap.yml", sourceDefinition("clear_target", CONNECTOR, target),
                    PIPELINE + ".tap.yml", """
                            version: tapstate/v1
                            kind: pipeline
                            id: first_clear
                            source: clear_source
                            settings: { read_mode: snapshot_only }
                            serve:
                              from: orders
                              sync:
                                - source: clear_target
                            """));
            assertThat(authoring.stopPublishingObservations()).isPositive();
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            try (var domain = openConfiguration(storage)) {
                var intents = domain.intents();
                assertThat(domain.preparations().read(PIPELINE).orElseThrow().phase())
                        .isEqualTo(PipelinePreparation.Phase.UNASSIGNED);
                var pending = intents.pendingStart(PIPELINE).orElseThrow();
                intents.failStart(pending, IoError.DOCUMENT_UNREADABLE, Map.of("id", PIPELINE, "field", "revision"));
                return new RejectedFirstStart(plugins, target, jar, pending.intent().scope());
            }
        }
    }

    private static MongoConfigurationDomain openConfiguration(PreparedNativeStore storage) {
        var settings = new MongoConnectionSettings(storage.configurationUri(), null, Duration.ofSeconds(5));
        return MongoConfigurationDomain.open(settings, storage.clusterId());
    }

    private static void assertCleared(ControlPlane control) {
        assertThat(control.pipelineStatus(PIPELINE)).containsEntry("displayState", "STOPPED")
                .containsEntry("stopState", "CLEARED").doesNotContainKey("failure");
        var item = control.pipelineCatalogItems(0).stream().filter(row -> PIPELINE.equals(row.get("id")))
                .findFirst().orElseThrow();
        assertThat(item.get("status")).isInstanceOfSatisfying(Map.class, status ->
                assertThat(status).containsEntry("displayState", "STOPPED").containsEntry("stopState", "CLEARED"));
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

    private static ControlPlane login(PreparedNativeStore storage, ServerHandle server) {
        var control = new ControlPlane(server.baseUrl());
        storage.loginAndAwaitBusiness(control);
        return control;
    }

    private static String sourceDefinition(String id, String connector, EndpointAddress address) {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: %s
                config: { uri: "%s" }
                """.formatted(id, connector, address.text("uri"));
    }
}
