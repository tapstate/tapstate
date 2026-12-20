package io.tapstate.e2e;

import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.testsupport.RequiresDocker;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;

/** Rewriting claim-keyed observation rows has no declarative specification word. */
@RequiresDocker
class StoppedPipelineStatusIT {
    private static final String PIPELINE = "stopped_status";
    private static final String TABLE = "orders";
    private static final String CONNECTOR = E2eConnectorJar.CONNECTOR_ID;

    @Test
    void stoppedStatusStaysStoppedAcrossMissingOrPriorClaimObservations(@TempDir Path directory) throws Exception {
        var source = EndpointAddress.uri(Files.createDirectory(directory.resolve("source")).toString());
        var target = EndpointAddress.uri(Files.createDirectory(directory.resolve("target")).toString());
        new FileEndpoints().seed(source, TABLE, SeedRows.generated(1));
        byte[] jar = Files.readAllBytes(E2eConnectorJar.buildInto(directory));
        var plugins = Files.createDirectory(directory.resolve("plugins"));

        try (var storage = PreparedNativeStore.create();
                var cache = MongoClients.create(storage.cacheUri());
                var server = InProcessServer.startPrepared(storage,
                        List.of("--" + ServerHandle.PLUGINS_DIRECTORY_SETTING + "=" + plugins))) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(CONNECTOR, jar);
            control.discoverSchema("stop_source", CONNECTOR, source.settings());
            control.apply(Map.of(
                    "stop_source.tap.yml", sourceDefinition("stop_source", source) + "mode: cdc\ntables: [orders]\n",
                    "stop_target.tap.yml", sourceDefinition("stop_target", target),
                    PIPELINE + ".tap.yml", """
                            version: tapstate/v1
                            kind: pipeline
                            id: %s
                            source: stop_source
                            settings: { read_mode: snapshot_and_cdc }
                            serve:
                              from: orders
                              sync:
                                - source: stop_target
                            """.formatted(PIPELINE)));

            control.lifecycle(PIPELINE, LifecycleVerb.START);
            var files = new FileEndpoints();
            Await.until("the pipeline to run and land its initial row",
                    () -> "RUNNING".equals(control.pipelineStatus(PIPELINE).get("state"))
                            && files.count(target, TABLE) == 1,
                    () -> String.valueOf(control.pipelineStatus(PIPELINE)));

            control.stop(PIPELINE, false);
            Await.until("the pipeline to settle as STOPPED/RETAINED", () -> {
                var status = control.pipelineStatus(PIPELINE);
                return "STOPPED".equals(status.get("state"))
                        && "STOPPED".equals(status.get("displayState"))
                        && "RETAINED".equals(status.get("stopState"))
                        && "STOPPED".equals(status.get("observedState"));
            }, () -> String.valueOf(control.pipelineStatus(PIPELINE)));

            assertThat(server.stopPublishingObservationsAndAwaitWorkers()).isPositive();
            var observations = SystemCollections.CACHE_PIPELINE_OBSERVATION.on(cache.getDatabase(storage.cacheDatabase()));
            var exact = observations.find(new Document("pipelineId", PIPELINE).append("state", "STOPPED")).first();
            assertThat(exact).isNotNull();

            // Replace the exact claim-keyed row with an earlier claimGeneration row in the same (scope, epoch).
            var priorId = new Document(exact.get("_id", Document.class));
            priorId.put("claimGeneration", priorId.getLong("claimGeneration") - 1L);
            Instant priorAt = exact.getDate("observedAt").toInstant().minusSeconds(120);
            var prior = new Document(exact);
            prior.put("_id", priorId);
            prior.put("observedAt", Date.from(priorAt));
            assertThat(observations.deleteMany(new Document("pipelineId", PIPELINE)).getDeletedCount()).isPositive();
            observations.insertOne(prior);

            var reused = control.pipelineStatus(PIPELINE);
            assertThat(reused).containsEntry("state", "STOPPED")
                    .containsEntry("displayState", "STOPPED")
                    .containsEntry("stopState", "RETAINED")
                    .containsEntry("observedState", "STOPPED");
            assertThat(Instant.parse(String.valueOf(reused.get("observedAt")))).isEqualTo(priorAt);
            assertCatalogStatus(control, "STOPPED", "STOPPED", "RETAINED");

            // Remove all observation rows for the stopped epoch; status must still project STOPPED from the checkpoint.
            assertThat(observations.deleteMany(new Document("pipelineId", PIPELINE)).getDeletedCount()).isOne();
            var absent = control.pipelineStatus(PIPELINE);
            assertThat(absent).containsEntry("state", "STOPPED")
                    .containsEntry("displayState", "STOPPED")
                    .containsEntry("stopState", "RETAINED")
                    .doesNotContainKey("observedState")
                    .doesNotContainKey("observedAt");
            assertCatalogStatus(control, "STOPPED", "STOPPED", "RETAINED");
        }
    }

    private static void assertCatalogStatus(
            ControlPlane control, String state, String displayState, String stopState) {
        var item = control.pipelineCatalogItems(0).stream()
                .filter(row -> PIPELINE.equals(row.get("id")))
                .findFirst()
                .orElseThrow();
        assertThat(item.get("status")).isInstanceOfSatisfying(Map.class, status ->
                assertThat(status).containsEntry("state", state)
                        .containsEntry("displayState", displayState)
                        .containsEntry("stopState", stopState));
    }

    private static String sourceDefinition(String id, EndpointAddress address) {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: %s
                config: { uri: "%s" }
                """.formatted(id, CONNECTOR, address.text("uri"));
    }
}
