package io.tapstate.e2e;

import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.testsupport.DockerGate;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;

class ColdClusterRecoveryIT {
    @Test void onlyThePriorRunningPipelineGetsASuccessorAfterEveryMemberIsGone(@TempDir Path directory) throws Exception {
        DockerGate.require();
        byte[] connector = Files.readAllBytes(E2eConnectorJar.buildInto(directory));
        Path source = Files.createDirectories(directory.resolve("source"));
        Path target = Files.createDirectories(directory.resolve("target"));
        Path stoppedTarget = Files.createDirectories(directory.resolve("stopped-target"));
        var input = EndpointAddress.uri(source.toString());
        var output = EndpointAddress.uri(target.toString());

        try (var files = new FileEndpoints(); var storage = PreparedNativeStore.create();
                var client = MongoClients.create(storage.cacheUri())) {
            var cache = client.getDatabase(storage.cacheDatabase());
            var queue = SystemCollections.CACHE_CLUSTER_RECOVERY_QUEUE.on(cache);
            var profile = SystemCollections.CACHE_CLUSTER_EXECUTION_PROFILES.on(cache);
            var intentionallyStopped = new Document("scope.pipelineId", "stopped");
            var running = new Document("scope.pipelineId", "running");
            var originals = TwoMemberCluster.startPrepared(storage, Duration.ofSeconds(12));
            long previous;
            try (originals) {
                originals.awaitBothMembers();
                var control = originals.first();
                control.registerConnector(E2eConnectorJar.CONNECTOR_ID, connector);
                files.seed(input, "orders", SeedRows.generated(12));
                control.discoverSchema("src", E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));
                control.apply(Map.of("source.tap.yml", Workspaces.cdcSourceYaml("src", source),
                        "target.tap.yml", Workspaces.targetYaml("tgt", target),
                        "stopped-target.tap.yml", Workspaces.targetYaml("stopped_tgt", stoppedTarget),
                        "running.tap.yml", Workspaces.pipelineYaml("running", "src", "tgt", "orders", 2),
                        "stopped.tap.yml", Workspaces.pipelineYaml("stopped", "src", "stopped_tgt", "orders", 2)));
                control.lifecycle("running", LifecycleVerb.START);
                Await.until("the original snapshot to land", Duration.ofMinutes(1),
                        () -> files.count(output, "orders") == 12, () -> "rows = " + files.count(output, "orders"));
                Await.until("the running checkpoint to be published", Duration.ofMinutes(1),
                        () -> control.state("running").filter(PipelineState.RUNNING::equals).isPresent(),
                        () -> control.state("running").toString());
                control.lifecycle("stopped", LifecycleVerb.START);
                Await.until("the other pipeline to reach RUNNING before stopping", Duration.ofMinutes(1),
                        () -> control.state("stopped").filter(PipelineState.RUNNING::equals).isPresent(),
                        () -> control.state("stopped").toString());
                control.stop("stopped", false);
                Await.until("the other pipeline to stay stopped", Duration.ofMinutes(1),
                        () -> control.state("stopped").filter(PipelineState.STOPPED::equals).isPresent(),
                        () -> control.state("stopped").toString());
                previous = control.executionGenerationOf("running").orElseThrow();
                assertThat(profile.find().first()).containsEntry("profileGeneration", 1L);
                originals.processCarrying(TwoMemberCluster.NODE_A).kill();
                originals.processCarrying(TwoMemberCluster.NODE_B).kill();
            }

            var claims = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(cache);
            var live = new Document("$expr", new Document("$gt", List.of("$leaseUntil", "$$NOW")));
            Await.until("every retained workload authorization to expire", Duration.ofMinutes(1),
                    () -> claims.countDocuments(live) == 0 && profile.find(
                            new Document("$expr", new Document("$lte", List.of("$authorizationUntil", "$$NOW")))).first() != null,
                    () -> "live retained claims = " + claims.countDocuments(live));
            files.cdc(input, "orders", CdcOp.INSERT, 1);

            try (var replacements = originals.restarted()) {
                replacements.awaitBothMembers();
                var control = replacements.first();
                Await.until("the original position to carry the offline change", Duration.ofMinutes(2),
                        () -> files.count(output, "orders") == 13,
                        () -> "rows = " + files.count(output, "orders") + ", queue = " + queue.find(running).first()
                                + ", failure = " + control.failure("running"));
                Await.until("the successor to record matching startup evidence", Duration.ofMinutes(1),
                        () -> queue.find(new Document(running).append("state", "RECOVERED")).first() != null,
                        () -> "queue = " + queue.find(running).first());
                assertThat(profile.find().first()).containsEntry("profileGeneration", 2L);
                assertThat(queue.find(running).first()).containsEntry("cause", "FULL_CLUSTER_RESTART")
                        .containsEntry("originalExecution", previous).containsEntry("successor", previous + 1)
                        .containsEntry("attempts", 1);
                assertThat(queue.find(intentionallyStopped).first()).containsEntry("state", "IDLE");
                assertThat(control.state("stopped")).contains(PipelineState.STOPPED);
            }
        }
    }
}
