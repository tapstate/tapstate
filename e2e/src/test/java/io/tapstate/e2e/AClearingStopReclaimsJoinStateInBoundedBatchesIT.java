package io.tapstate.e2e;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.testsupport.RequiresDocker;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;

import static org.assertj.core.api.Assertions.assertThat;

/** Observes MongoDB delete work and timed node leases during a real clearing Stop. */
@RequiresDocker
class AClearingStopReclaimsJoinStateInBoundedBatchesIT {
    @Container private static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:7.0"));
    private static final String PIPELINE = "join_resume";
    private static final int RETAINED_FACTS = 16_384;
    private static final int BATCH = 256;
    private static final int BATCHES = 3;
    private static final Duration BOUND = Duration.ofSeconds(60);

    @Test
    @Timeout(300)
    void clearingStopBoundsDeleteWorkWhileNodeLeasesRenew(@TempDir Path directory) throws Exception {
        Path source = Files.createDirectory(directory.resolve("source"));
        Path target = Files.createDirectory(directory.resolve("target"));
        FileEndpoints.replaceTable(source.resolve("orders.csv"), "id,seq\n10,1\n11,1\n");
        FileEndpoints.replaceTable(source.resolve("customers.csv"), "id,seq\n1,7\n");
        try (var storage = PreparedNativeStore.createOn(MONGO);
             var cluster = TwoMemberCluster.startPrepared(storage, Duration.ofSeconds(15));
             var client = MongoClients.create(storage.cacheUri());
             var files = new FileEndpoints()) {
            cluster.awaitBothMembers();
            var control = cluster.first();
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID, Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
            control.apply(AJoinResumesAfterItsTargetConfirmsIT.workspace(source, target));
            control.discoverSchema("src", E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            AJoinResumesAfterItsTargetConfirmsIT.awaitJoined(files, EndpointAddress.uri(target.toString()), 7L);

            control.stop(PIPELINE, false);
            Await.until("the join to stop with its state kept", BOUND,
                    () -> control.state(PIPELINE).filter(PipelineState.STOPPED::equals).isPresent(),
                    () -> control.pipelineStatus(PIPELINE).toString());
            var original = NativePipelineScopes.current(storage, PIPELINE);
            var cache = client.getDatabase(storage.cacheDatabase());
            var facts = SystemCollections.CACHE_JOIN_FACTS.on(cache);
            var originalFacts = new Document("_id.placement.scope", NativePipelineScopes.document(original));
            fillRetainedFacts(facts, originalFacts);
            long before = facts.countDocuments(originalFacts);

            var claims = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(cache);
            var delete = new Document("ns", facts.getNamespace().getFullName()).append("op", "remove");
            var fullBatch = new Document(delete).append("ndeleted", BATCH);
            var profile = cache.getCollection("system.profile");
            cache.runCommand(new Document("profile", 1).append("filter", delete));
            try {
                var cli = CliOnce.runWithPassword("e2e-password", List.of("-Duser.home=" + directory),
                        "-c", cluster.processCarrying(TwoMemberCluster.NODE_A).baseUrl().toString(), "-u", "e2e",
                        "stop", PIPELINE, "-y");
                assertThat(cli.exitCode()).as("%s%n%s", cli.stdout(), cli.stderr()).isZero();
                NativePipelineScopes.awaitCleared(control, storage, original, BOUND);
                Await.until("the first full batch to remove retired join facts", BOUND,
                        () -> profile.countDocuments(fullBatch) > 0 && facts.countDocuments(originalFacts) <= before - BATCH,
                        () -> "old join facts=" + facts.countDocuments(originalFacts));

                var activeNodes = liveNodes(claims);
                assertThat(activeNodes).hasSize(2);
                Await.until("three committed cleanup batches and a new renewal of each node lease", BOUND, () ->
                                facts.countDocuments(originalFacts) <= before - (long) BATCHES * BATCH
                                        && profile.countDocuments(fullBatch) >= BATCHES && leasesAdvanced(claims, activeNodes),
                        () -> "old join facts=" + facts.countDocuments(originalFacts) + ", live node leases=" + liveNodes(claims));

                var batches = profile.find(fullBatch).projection(new Document("_id", 0).append("keysExamined", 1)
                        .append("docsExamined", 1).append("planSummary", 1).append("ndeleted", 1).append("millis", 1))
                        .into(new ArrayList<>());
                System.out.println("Retired join delete batches: " + batches);
                assertThat(batches).hasSizeGreaterThanOrEqualTo(BATCHES).allSatisfy(batch -> {
                    assertThat(batch.get("keysExamined", Number.class).longValue())
                            .as("index keys examined for one retired join batch: %s", batch).isLessThanOrEqualTo(4L * BATCH);
                    assertThat(batch.get("docsExamined", Number.class).longValue())
                            .as("documents examined for one retired join batch: %s", batch).isLessThanOrEqualTo(4L * BATCH);
                });
                assertThat(facts.countDocuments(originalFacts)).as("the old generation still has more batches to reclaim")
                        .isPositive();
                assertThat(control.clusterMemberNodeIds()).containsExactlyInAnyOrder(TwoMemberCluster.NODE_A, TwoMemberCluster.NODE_B);
            } finally {
                cache.runCommand(new Document("profile", 0).append("filter", "unset"));
            }
        }
    }

    private static void fillRetainedFacts(MongoCollection<Document> facts, Document originalFacts) {
        // Preserve the real retired placement while scaling the fixture independently of connector throughput.
        var existing = facts.find(originalFacts).into(new ArrayList<>());
        assertThat(existing).hasSize(2);
        var sample = existing.getFirst();
        var id = sample.get("_id", Document.class);
        var batch = new ArrayList<Document>();
        for (int key = existing.size(); key < RETAINED_FACTS; key++) {
            batch.add(new Document(sample).append("_id", new Document(id).append("key", "cleanup-fixture-" + key)));
            if (batch.size() == 1024 || key == RETAINED_FACTS - 1) {
                facts.insertMany(batch);
                batch.clear();
            }
        }
        assertThat(facts.countDocuments(originalFacts)).isEqualTo(RETAINED_FACTS);
    }

    private static List<Document> liveNodes(MongoCollection<Document> claims) {
        return claims.find(new Document("resourceType", "NODE_SESSION")
                        .append("$expr", new Document("$gt", List.of("$leaseUntil", "$$NOW"))))
                .into(new ArrayList<>());
    }

    private static boolean leasesAdvanced(MongoCollection<Document> claims, List<Document> original) {
        var current = liveNodes(claims);
        return original.stream().allMatch(before -> current.stream().anyMatch(after ->
                before.get("_id").equals(after.get("_id"))
                        && before.get("ownerBootId").equals(after.get("ownerBootId"))
                        && before.get("claimGeneration").equals(after.get("claimGeneration"))
                        && after.getDate("leaseUntil").after(before.getDate("leaseUntil"))));
    }
}
