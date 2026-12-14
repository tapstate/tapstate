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
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.startupcheck.OneShotStartupCheckStrategy;

import static org.assertj.core.api.Assertions.assertThat;

/** Uses the server packaged in the released image to leave an actual stopped installation for takeover. */
class ColdClusterUpgradeIT {
    private static final String RELEASE = "ghcr.io/tapstate/tapstate:0.9.0";
    private static final String RELEASE_REVISION = "87c545cf0211e1d60764cde7d3fde2da9728cd66";

    @Test void thePublishedInstallationHasTheSameTakeoverAsAWholeClusterRestart(@TempDir Path directory) throws Exception {
        UpgradeLaneGate.require();
        DockerGate.require();
        ColdClusterRecoveryIT.assertTakeover(directory, releasedJar(directory));
    }

    @Test void aPipelinePausedOnTheReleasedInstallationResumesItsSavedPosition(@TempDir Path directory) throws Exception {
        UpgradeLaneGate.require();
        DockerGate.require();
        var release = releasedJar(directory);
        var connector = Files.readAllBytes(E2eConnectorJar.buildInto(directory));
        var reads = Files.createDirectory(directory.resolve("reads"));
        var pipeline = ColdClusterRecoveryIT.InitialRead.create(directory, reads, "paused_at_upgrade", "cdc_only");
        var wait = Duration.ofMinutes(1);
        try (var files = new FileEndpoints();
                var storage = PreparedNativeStore.createFromRelease(release, directory, TwoMemberCluster.NODE_A);
                var client = MongoClients.create(storage.cacheUri())) {
            var cache = client.getDatabase(storage.cacheDatabase());
            var cursorKey = new Document("_id.scope.pipelineId", pipeline.id());
            var cursor = SystemCollections.DIRECT_CHANNEL_OFFSETS.on(cache);
            var queue = SystemCollections.CACHE_CLUSTER_RECOVERY_QUEUE.on(cache);
            var capacity = SystemCollections.CACHE_CLUSTER_CAPACITY_OCCUPANCY.on(cache);
            var claims = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(cache);
            var claimKey = new Document("_id.resourceType", "PIPELINE_ACTUATION").append("_id.resourceId", pipeline.id());
            var pipelineScope = new Document("scope.pipelineId", pipeline.id());
            var originals = TwoMemberCluster.startReleased(storage, Duration.ofSeconds(12), release);
            long oldExecution;
            long issuingClaim;
            long oldMembershipRevision;
            Document savedPosition;
            try (originals) {
                originals.awaitBothMembers();
                var control = originals.first();
                control.registerConnector(E2eConnectorJar.CONNECTOR_ID, connector);
                originals.processCarrying(TwoMemberCluster.NODE_B).kill();
                Await.until("the released cluster's sole survivor to be visible", wait,
                        () -> control.clusterMemberNodeIdsIfAnswered().filter(List.of(storage.clusterId())::equals).isPresent(),
                        () -> control.clusterMemberNodeIdsIfAnswered().toString());
                pipeline.start(control, files, Map.of());
                Await.until("the released pipeline to accept its starting position", wait,
                        () -> cursor.countDocuments(new Document(cursorKey).append("current.anchor", new Document("$type", "string"))) == 1,
                        () -> cursor.find(cursorKey).first() + " " + control.failure(pipeline.id()));
                files.cdc(pipeline.sourceAddress(), "orders", CdcOp.INSERT, 1);
                Await.until("the released pipeline to acknowledge row 4", wait,
                        () -> cursor.countDocuments(new Document(cursorKey)
                                .append("cursor.sinkAcked.sequence", new Document("$gt", 0L))) == 1
                                && files.fetch(pipeline.targetAddress(), "orders", Map.of("id", 4L)).isPresent(),
                        () -> cursor.find(cursorKey).first() + " " + control.failure(pipeline.id()));
                control.lifecycle(pipeline.id(), LifecycleVerb.PAUSE);
                Await.until("the released pipeline to pause", wait,
                        () -> control.state(pipeline.id()).filter(PipelineState.PAUSED::equals).isPresent(),
                        () -> control.state(pipeline.id()).toString());
                oldExecution = control.executionGenerationOf(pipeline.id()).orElseThrow();
                var oldClaim = claims.find(claimKey).first();
                assertThat(oldClaim)
                        .containsEntry("executionNodeIds", List.of(storage.clusterId()))
                        .containsEntry("executionGeneration", oldExecution);
                issuingClaim = oldClaim.getLong("executionClaimGeneration");
                var oldMembership = SystemCollections.CACHE_CLUSTER_MEMBERSHIP.on(cache).find().first();
                assertThat(oldMembership)
                        .containsEntry("activeNodeIds", List.of(TwoMemberCluster.NODE_A, TwoMemberCluster.NODE_B));
                oldMembershipRevision = oldMembership.getLong("revision");
                savedPosition = cursor.find(cursorKey).first().get("cursor", Document.class).get("sinkAcked", Document.class);
                originals.processCarrying(TwoMemberCluster.NODE_A).kill();
            }
            var live = new Document("$expr", new Document("$gt", List.of("$leaseUntil", "$$NOW")));
            Await.until("all released execution authorizations to expire", wait,
                    () -> claims.countDocuments(live) == 0, () -> "live leases = " + claims.countDocuments(live));
            files.cdc(pipeline.sourceAddress(), "orders", CdcOp.INSERT, 1);
            try (var replacements = originals.restarted()) {
                replacements.awaitBothMembers();
                var control = replacements.first();
                Await.until("the upgraded PAUSED checkpoint to be published", wait,
                        () -> control.state(pipeline.id()).filter(PipelineState.PAUSED::equals).isPresent(),
                        () -> control.state(pipeline.id()) + " " + control.failure(pipeline.id()));
                assertThat(control.executionGenerationOf(pipeline.id())).contains(oldExecution);
                assertThat(queue.find(pipelineScope).first()).containsEntry("state", "IDLE");
                assertThat(capacity.find(pipelineScope).first()).containsEntry("receiptCount", 0L)
                        .containsEntry("legacyPausedExecution", new Document("executionGeneration", oldExecution)
                                .append("claimGeneration", issuingClaim).append("membershipRevision", oldMembershipRevision))
                        .doesNotContainKeys("reservation", "nativeRunning", "lastProfileGeneration");
                assertThat(cursor.find(cursorKey).first().get("cursor", Document.class).get("sinkAcked", Document.class))
                        .isEqualTo(savedPosition);
                assertThat(files.count(pipeline.targetAddress(), "orders")).isEqualTo(1);

                control.lifecycle(pipeline.id(), LifecycleVerb.RESUME);
                Await.until("the upgraded pipeline to resume or publish a refusal", wait,
                        () -> files.fetch(pipeline.targetAddress(), "orders", Map.of("id", 5L)).isPresent()
                                || control.state(pipeline.id()).filter(PipelineState.FAILED::equals).isPresent(),
                        () -> queue.find(pipelineScope).first() + " " + control.failure(pipeline.id()));
                assertThat(files.fetch(pipeline.targetAddress(), "orders", Map.of("id", 5L)))
                        .as("offline row after resume, queue: %s, failure: %s",
                                queue.find(pipelineScope).first(), control.failure(pipeline.id())).isPresent();
                files.cdc(pipeline.sourceAddress(), "orders", CdcOp.INSERT, 1);
                Await.until("the upgraded pipeline to prove startup and deliver the next row", wait,
                        () -> queue.countDocuments(new Document(pipelineScope).append("state", "RECOVERED")) == 1
                                && files.fetch(pipeline.targetAddress(), "orders", Map.of("id", 6L)).isPresent()
                                && control.state(pipeline.id()).filter(PipelineState.RUNNING::equals).isPresent(),
                        () -> queue.find(pipelineScope).first() + " " + control.failure(pipeline.id()));
                assertThat(queue.find(pipelineScope).first()).containsEntry("originalExecution", oldExecution)
                        .containsEntry("successor", oldExecution + 1).containsEntry("attempts", 1);
                assertThat(control.executionGenerationOf(pipeline.id())).contains(oldExecution + 1);
                assertThat(files.count(pipeline.targetAddress(), "orders")).isEqualTo(3);
            }
        }
    }

    private static Path releasedJar(Path directory) throws Exception {
        Path jar = directory.resolve("tapstate-0.9.0.jar");
        try (var image = new GenericContainer<>(RELEASE)
                .withCreateContainerCmdModifier(command -> command.withEntrypoint("java", "-version").withCmd())
                .withStartupCheckStrategy(new OneShotStartupCheckStrategy())) {
            image.start();
            var origin = image.getDockerClient().inspectImageCmd(image.getContainerInfo().getImageId()).exec();
            assertThat(origin.getConfig().getLabels()).containsEntry("org.opencontainers.image.revision", RELEASE_REVISION);
            assertThat(origin.getRepoDigests()).anyMatch(digest -> digest.startsWith("ghcr.io/tapstate/tapstate@sha256:"));
            System.out.println("Released upgrade origin " + RELEASE + " " + origin.getRepoDigests());
            image.copyFileFromContainer("/opt/tapstate/tapstate.jar", jar.toString());
        }
        return jar;
    }
}
