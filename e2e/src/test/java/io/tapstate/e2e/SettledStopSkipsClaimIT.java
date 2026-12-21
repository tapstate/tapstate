package io.tapstate.e2e;

import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.testsupport.RequiresDocker;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;

/** Restarting over a settled STOPPED pipeline must not acquire a fresh actuation claim. */
@RequiresDocker
class SettledStopSkipsClaimIT {
    private static final String PIPELINE = "settled_stop";
    private static final String TABLE = "orders";
    private static final String CONNECTOR = E2eConnectorJar.CONNECTOR_ID;

    @Test
    void restartedServerSkipsActuationClaimForSettledStoppedPipeline(@TempDir Path directory) throws Exception {
        var source = EndpointAddress.uri(Files.createDirectory(directory.resolve("source")).toString());
        var target = EndpointAddress.uri(Files.createDirectory(directory.resolve("target")).toString());
        new FileEndpoints().seed(source, TABLE, SeedRows.generated(1));
        byte[] jar = Files.readAllBytes(E2eConnectorJar.buildInto(directory));
        var plugins = Files.createDirectory(directory.resolve("plugins"));

        try (var storage = PreparedNativeStore.create();
                var cache = MongoClients.create(storage.cacheUri());
                var config = MongoClients.create(storage.configurationUri())) {
            var claims = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(cache.getDatabase(storage.cacheDatabase()));
            var observations = SystemCollections.CACHE_PIPELINE_OBSERVATION.on(cache.getDatabase(storage.cacheDatabase()));
            var alerts = SystemCollections.ALERT_INSTANCES.on(config.getDatabase(storage.configurationDatabase()));
            var claimFilter = new Document("_id.resourceType", WorkloadClaimType.PIPELINE_ACTUATION.name())
                    .append("_id.resourceId", PIPELINE);
            var obsFilter = new Document("pipelineId", PIPELINE);
            var pendingAlertFilter = new Document("_id.resourceKind", "pipeline")
                    .append("_id.resourceId", PIPELINE)
                    .append("quality", new Document("$ne", "UNKNOWN"));

            try (var first = InProcessServer.startPrepared(storage,
                    List.of("--" + ServerHandle.PLUGINS_DIRECTORY_SETTING + "=" + plugins))) {
                var control = new ControlPlane(first.baseUrl());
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
                            && "STOPPED".equals(status.get("observedState"))
                            && alerts.countDocuments(pendingAlertFilter) == 0;
                }, () -> String.valueOf(control.pipelineStatus(PIPELINE)));

                assertThat(first.stopPublishingObservationsAndAwaitWorkers()).isPositive();
            }

            var claimBefore = claims.find(claimFilter).first();
            assertThat(claimBefore).isNotNull();
            long obsCountBefore = observations.countDocuments(obsFilter);
            assertThat(obsCountBefore).isPositive();

            Document claimStopped;
            long obsCountStopped;
            try (var second = InProcessServer.startPrepared(storage,
                    List.of("--" + ServerHandle.PLUGINS_DIRECTORY_SETTING + "=" + plugins,
                            "--tapstate.cluster.workload-claim-renew-interval=1s",
                            "--tapstate.cluster.workload-claim-ttl=10s"))) {
                var control = new ControlPlane(second.baseUrl());
                storage.loginAndAwaitBusiness(control);
                assertThat(second.stopPublishingObservations()).isOne();
                second.awaitAlertScanReady();
                var tick = second.publishingObservations();
                // Drive ticks past at least one claim retry interval so an earlier startup retry window cannot mask a claim acquisition.
                long deadline = System.nanoTime() + java.time.Duration.ofMillis(1300).toNanos();
                int ticks = 0;
                while (ticks < 3 || System.nanoTime() - deadline < 0) {
                    tick.run();
                    second.awaitConvergenceIdle();
                    second.awaitStopWorkerIdle(PIPELINE);
                    ticks++;
                }

                var claimAfter = claims.find(claimFilter).first();
                assertThat(claimAfter).isNotNull();
                assertThat(claimAfter.getLong("claimGeneration")).isEqualTo(claimBefore.getLong("claimGeneration"));
                assertThat(claimAfter.getString("ownerBootId")).isEqualTo(claimBefore.getString("ownerBootId"));
                assertThat(claimAfter.getDate("leaseUntil")).isEqualTo(claimBefore.getDate("leaseUntil"));
                assertThat(observations.countDocuments(obsFilter)).isEqualTo(obsCountBefore);

                // Explicit START must break out of the claim-free skip and acquire a fresh actuation claim.
                control.lifecycle(PIPELINE, LifecycleVerb.START);
                Await.until("the restarted pipeline to run again", () -> {
                    tick.run();
                    second.awaitConvergenceIdle();
                    return "RUNNING".equals(control.pipelineStatus(PIPELINE).get("state"));
                }, () -> String.valueOf(control.pipelineStatus(PIPELINE)));

                var claimStarted = claims.find(claimFilter).first();
                assertThat(claimStarted).isNotNull();
                assertThat(claimStarted.getLong("claimGeneration")).isGreaterThan(claimBefore.getLong("claimGeneration"));
                assertThat(claimStarted.getString("ownerBootId")).isNotEqualTo(claimBefore.getString("ownerBootId"));

                // Stop again, settle, and remove all observations so a third server must recover publication via a fresh claim.
                control.stop(PIPELINE, false);
                Await.until("the restarted pipeline to settle as STOPPED/RETAINED again", () -> {
                    tick.run();
                    second.awaitConvergenceIdle();
                    second.awaitStopWorkerIdle(PIPELINE);
                    var status = control.pipelineStatus(PIPELINE);
                    return "STOPPED".equals(status.get("state"))
                            && "STOPPED".equals(status.get("displayState"))
                            && "RETAINED".equals(status.get("stopState"))
                            && "STOPPED".equals(status.get("observedState"))
                            && alerts.countDocuments(pendingAlertFilter) == 0;
                }, () -> String.valueOf(control.pipelineStatus(PIPELINE)));
                second.awaitObservationWorkersIdle();
                claimStopped = claims.find(claimFilter).first();
                assertThat(claimStopped).isNotNull();
                obsCountStopped = observations.countDocuments(obsFilter);
                assertThat(obsCountStopped).isPositive();
                assertThat(observations.deleteMany(obsFilter).getDeletedCount()).isEqualTo(obsCountStopped);
            }

            try (var third = InProcessServer.startPrepared(storage,
                    List.of("--" + ServerHandle.PLUGINS_DIRECTORY_SETTING + "=" + plugins,
                            "--tapstate.cluster.workload-claim-renew-interval=1s",
                            "--tapstate.cluster.workload-claim-ttl=10s"))) {
                var control = new ControlPlane(third.baseUrl());
                storage.loginAndAwaitBusiness(control);
                assertThat(third.stopPublishingObservations()).isOne();
                third.awaitAlertScanReady();
                var tick = third.publishingObservations();
                Await.until("missing STOPPED observation to trigger recovery publication", () -> {
                    tick.run();
                    third.awaitConvergenceIdle();
                    third.awaitStopWorkerIdle(PIPELINE);
                    var recovered = control.pipelineStatus(PIPELINE);
                    return "STOPPED".equals(recovered.get("observedState"))
                            && observations.countDocuments(obsFilter) > 0;
                }, () -> String.valueOf(control.pipelineStatus(PIPELINE)));
                var claimRecovered = claims.find(claimFilter).first();
                assertThat(claimRecovered).isNotNull();
                assertThat(claimRecovered.getLong("claimGeneration")).isGreaterThan(claimStopped.getLong("claimGeneration"));
                assertThat(claimRecovered.getString("ownerBootId")).isNotEqualTo(claimStopped.getString("ownerBootId"));
            }
        }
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
