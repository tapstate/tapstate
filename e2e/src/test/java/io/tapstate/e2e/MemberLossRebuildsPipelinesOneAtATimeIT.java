package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.mongodb.client.MongoChangeStreamCursor;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.testsupport.DockerGate;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class MemberLossRebuildsPipelinesOneAtATimeIT {
    private static final Duration WAIT = Duration.ofMinutes(2);
    private static final List<String> NODES = List.of("node-a", "node-b", "node-c");
    private static final String VICTIM = "node-c";
    private static final String TABLE = "orders";

    @Test void oneKillQueuesThreeExecutionsAndEachResumesItsOwnPosition(@TempDir Path directory) throws IOException {
        DockerGate.require();
        byte[] connector = Files.readAllBytes(E2eConnectorJar.buildInto(directory));
        try (var files = new FileEndpoints(); var storage = PreparedNativeStore.create();
                var cluster = PartitionableCluster.startPrepared(storage, NODES);
                var client = MongoClients.create(storage.cacheUri())) {
            var control = cluster.member(NODES.getFirst());
            var cache = client.getDatabase(storage.cacheDatabase());
            var started = startLanes(directory, connector, files, cluster, cache);
            var lanes = started.lanes();
            var original = started.original();
            var queue = SystemCollections.CACHE_CLUSTER_RECOVERY_QUEUE.on(cache);
            try (var changes = queue.watch().maxAwaitTime(250, TimeUnit.MILLISECONDS).cursor()) {
                cluster.process(VICTIM).kill();
                deliverAfterKill(files, control, lanes, original, queue);
                assertOnePermitInTheDurableHistory(changes, lanes.size());
            }

            assertThat(items(queue)).hasSize(3).allSatisfy(item -> {
                String id = item.getEmbedded(List.of("scope", "pipelineId"), String.class);
                long oldExecution = original.get(id);
                assertThat(item).containsEntry("state", "RECOVERED").containsEntry("attempts", 1)
                        .containsEntry("originalExecution", oldExecution).containsEntry("successor", oldExecution + 1);
                assertThat(control.executionGenerationOf(id)).contains(oldExecution + 1);
                assertThat(files.count(lanes.get(id).output(), TABLE)).isEqualTo(2);
            });
        }
    }

    @Test void recoveryPausesBelowQuorumAndResumesTheSameQueue(@TempDir Path directory) throws IOException {
        DockerGate.require();
        byte[] connector = Files.readAllBytes(E2eConnectorJar.buildInto(directory));
        try (var files = new FileEndpoints(); var storage = PreparedNativeStore.create();
                var cluster = PartitionableCluster.startPrepared(storage, NODES);
                var client = MongoClients.create(storage.cacheUri())) {
            var cache = client.getDatabase(storage.cacheDatabase());
            var started = startLanes(directory, connector, files, cluster, cache);
            var queue = SystemCollections.CACHE_CLUSTER_RECOVERY_QUEUE.on(cache);
            var claims = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(cache);
            var coordinator = new Document("_id.resourceType", "CLUSTER_RECOVERY");
            cluster.process(VICTIM).kill();
            Await.answered("one issued recovery and three retained queue items", WAIT,
                    () -> items(queue).size() == 3 ? startingItem(queue) : Optional.empty());
            var holder = claims.find(coordinator).first();
            assertThat(holder).isNotNull();
            String failedOwner = holder.getString("ownerNodeId");
            assertThat(failedOwner).isIn("node-a", "node-b");
            String survivor = failedOwner.equals("node-a") ? "node-b" : "node-a";
            var control = cluster.member(survivor);
            var beforeKill = items(queue);
            assertThat(beforeKill.stream().filter(row -> !row.containsKey("successor"))).isNotEmpty();
            assertThat(beforeKill.stream().filter(row -> "RECOVERED".equals(row.getString("state")))).isEmpty();
            var sequence = beforeKill.stream().map(row -> row.getLong("enqueueSequence")).toList();
            cluster.process(failedOwner).kill();
            Await.until("the surviving endpoint to report lost quorum and a waiting item", WAIT,
                    () -> waitingForQuorum(control.clusterReading()),
                    control::clusterReading);
            var activeClaims = new Document("_id.resourceType", new Document("$in", List.of("CLUSTER_RECOVERY", "PIPELINE_ACTUATION")))
                    .append("$expr", new Document("$gt", List.of("$leaseUntil", "$$NOW")));
            Await.until("the old recovery and pipeline authorities to expire", WAIT,
                    () -> claims.countDocuments(activeClaims) == 0, () -> "live claims=" + claims.countDocuments(activeClaims));
            var paused = items(queue);
            assertThat(paused.stream().map(row -> row.getLong("enqueueSequence"))).containsExactlyElementsOf(sequence);
            assertThat(paused.stream().map(row -> row.get("successor")).toList())
                    .containsExactlyElementsOf(beforeKill.stream().map(row -> row.get("successor")).toList());
            var beforeAck = new LinkedHashMap<String, Document>();
            started.lanes().keySet().forEach(id -> beforeAck.put(id, acknowledgement(cache, id)));
            for (var lane : started.lanes().values()) Files.createFile(lane.writeHold());
            started.lanes().values().forEach(lane -> files.cdc(lane.input(), TABLE, CdcOp.INSERT, 1));
            long checkpoint = System.nanoTime() + Duration.ofSeconds(3).toNanos();
            Await.until("the pending data to stay unacknowledged without a quorum", WAIT, () -> {
                assertThat(items(queue)).isEqualTo(paused);
                beforeAck.forEach((id, old) -> assertThat(acknowledgement(cache, id)).isEqualTo(old));
                for (var lane : started.lanes().values()) {
                    assertThat(lane.enteredHeldWrite()).as("external sink entry on %s", lane.id()).isFalse();
                    assertThat(files.count(lane.output(), TABLE)).isEqualTo(1);
                }
                return System.nanoTime() >= checkpoint;
            }, control::clusterReading);

            for (var lane : started.lanes().values()) Files.delete(lane.writeHold());
            cluster.restart(VICTIM);
            cluster.awaitMembers(survivor, 2);
            Await.until("the new holder to complete the retained queue and deliver all three sentinels", WAIT,
                    () -> items(queue).stream().filter(row -> "RECOVERED".equals(row.getString("state"))).count() == 3
                            && started.lanes().values().stream().allMatch(lane ->
                                    files.fetch(lane.output(), TABLE, Map.of("id", lane.initialOffset() + 2)).isPresent()),
                    () -> items(queue).toString());
            assertThat(claims.find(coordinator).first().getString("ownerNodeId")).isNotEqualTo(failedOwner);
            var resumed = items(queue);
            assertThat(resumed.stream().map(row -> row.getLong("enqueueSequence"))).containsExactlyElementsOf(sequence);
            for (int index = 0; index < resumed.size(); index++) {
                var row = resumed.get(index);
                String id = row.getEmbedded(List.of("scope", "pipelineId"), String.class);
                long original = started.original().get(id);
                assertThat(row).containsEntry("originalExecution", original);
                var saved = paused.get(index);
                int attempts = saved.getInteger("attempts");
                // An already issued job may need a new attempt once its original authority expires.
                assertThat(row.getInteger("attempts")).isBetween(Math.max(1, attempts), attempts + 1);
                assertThat(row.getLong("successor")).isEqualTo(original + row.getInteger("attempts"));
            }
        }
    }

    private static boolean waitingForQuorum(String reading) {
        if (!reading.startsWith("200 ")) return false;
        var projection = Document.parse(reading.substring(4));
        return Boolean.FALSE.equals(projection.getEmbedded(List.of("observation", "quorumPresent"), Boolean.class))
                && projection.getList("pipelines", Document.class).stream().anyMatch(row ->
                        "WAITING_QUORUM".equals(row.getEmbedded(List.of("recovery", "status"), String.class)));
    }

    @Test void anOversizedRebuildExhaustsItsAttemptsWhileOtherPipelinesRecover(@TempDir Path directory) throws IOException {
        DockerGate.require();
        byte[] connector = Files.readAllBytes(E2eConnectorJar.buildInto(directory));
        try (var files = new FileEndpoints(); var storage = PreparedNativeStore.create();
                var cluster = PartitionableCluster.startPrepared(storage.configurationUri(), storage.clusterId(), NODES,
                        storage.username(), storage.password(), List.of("--tapstate.execution.cluster-capacity.writers=8",
                                "--tapstate.execution.max-connector-instances-per-member=16",
                                "--tapstate.cluster.workload-claim-ttl=12s", "--tapstate.cluster.workload-claim-renew-interval=3s"));
                var client = MongoClients.create(storage.cacheUri())) {
            NODES.forEach(node -> storage.awaitBusiness(cluster.member(node)));
            var cache = client.getDatabase(storage.cacheDatabase());
            var started = startLanes(directory, connector, files, cluster, cache, 18);
            var oversized = started.lanes().get("recovery_1");
            var queue = SystemCollections.CACHE_CLUSTER_RECOVERY_QUEUE.on(cache);
            try (var changes = queue.watch().maxAwaitTime(250, TimeUnit.MILLISECONDS).cursor()) {
                cluster.process(VICTIM).kill();
                Await.until("all three member-loss entries to be recorded", WAIT,
                        () -> items(queue).size() == 3, () -> items(queue).toString());
                started.lanes().values().forEach(lane -> files.cdc(lane.input(), TABLE, CdcOp.INSERT, 1));
                var failures = new LinkedHashMap<Integer, String>();
                Await.until("the oversized item to exhaust its bounded attempts", WAIT, () -> {
                    var change = changes.tryNext();
                    if (change == null) return false;
                    var row = change.getFullDocument();
                    if (row == null || !oversized.id().equals(row.getEmbedded(List.of("scope", "pipelineId"), String.class))
                            || !"writers".equals(row.getString("reason"))) return false;
                    assertThat(row.containsKey("successor")).isFalse();
                    failures.put(row.getInteger("attempts"), row.getString("state"));
                    return "REBUILD_FAILED".equals(row.getString("state"));
                }, () -> items(queue).toString());
                assertThat(failures).hasSize(3).containsEntry(1, "RETRY_BACKOFF")
                        .containsEntry(2, "RETRY_BACKOFF").containsEntry(3, "REBUILD_FAILED");
            }
            Await.until("the two smaller items to recover and deliver their CDC", WAIT,
                    () -> items(queue).stream().filter(row -> "RECOVERED".equals(row.getString("state"))).count() == 2
                            && started.lanes().values().stream().filter(lane -> !lane.equals(oversized))
                                    .allMatch(lane -> files.count(lane.output(), TABLE) == 2),
                    () -> items(queue).toString());
            var control = cluster.member(NODES.getFirst());
            assertThat(control.executionGenerationOf(oversized.id())).contains(started.original().get(oversized.id()));
            assertThat(files.count(oversized.output(), TABLE)).isEqualTo(1);
        }
    }

    private record RunningLanes(Map<String, Lane> lanes, Map<String, Long> original) {}

    private static RunningLanes startLanes(Path directory, byte[] connector, FileEndpoints files,
            PartitionableCluster cluster, MongoDatabase cache) throws IOException {
        return startLanes(directory, connector, files, cluster, cache, 3);
    }

    private static RunningLanes startLanes(Path directory, byte[] connector, FileEndpoints files,
            PartitionableCluster cluster, MongoDatabase cache, int firstWriters) throws IOException {
        var control = cluster.member(NODES.getFirst());
        cluster.awaitMembers(NODES.getFirst(), NODES.size());
        Await.until("three committed active members", WAIT,
                () -> control.clusterMembers().stream().filter(member -> "ACTIVE".equals(member.state())).count() == 3,
                () -> control.clusterMembers().toString());
        control.registerConnector(E2eConnectorJar.CONNECTOR_ID, connector);

        var lanes = new LinkedHashMap<String, Lane>();
        var resources = new LinkedHashMap<String, String>();
        for (int index = 1; index <= 3; index++) {
            var lane = Lane.create(directory, index);
            lanes.put(lane.id(), lane);
            lane.prepare(control, files, resources, index == 1 ? firstWriters : 3);
        }
        control.apply(resources);
        var original = new LinkedHashMap<String, Long>();
        for (var lane : lanes.values()) {
            control.lifecycle(lane.id(), LifecycleVerb.START);
            Await.until(lane.id() + " to run on the member that will be killed", WAIT,
                    () -> control.state(lane.id()).filter(PipelineState.RUNNING::equals).isPresent()
                            && control.membersCarryingPartOf(lane.id()).contains(VICTIM)
                            && lane.offsets().contains(lane.initialOffset()),
                    () -> control.state(lane.id()) + " " + control.failure(lane.id())
                            + " members=" + control.membersCarryingPartOf(lane.id()) + " offsets=" + lane.offsets());
            files.cdc(lane.input(), TABLE, CdcOp.INSERT, 1);
            Await.until(lane.id() + " to land and durably acknowledge its first CDC row", WAIT,
                    () -> files.count(lane.output(), TABLE) == 1 && acknowledgedCdc(cache, lane.id()),
                    () -> "rows=" + files.count(lane.output(), TABLE) + " ack=" + acknowledgement(cache, lane.id()));
            original.put(lane.id(), control.executionGenerationOf(lane.id()).orElseThrow());
        }

        return new RunningLanes(lanes, original);
    }

    private static void deliverAfterKill(FileEndpoints files, ControlPlane control, Map<String, Lane> lanes,
            Map<String, Long> original, MongoCollection<Document> queue) {
        for (int recovered = 0; recovered < lanes.size(); recovered++) {
            Document item = Await.answered("the next durable rebuild to hold the sole permit", WAIT,
                    () -> startingItem(queue));
            String id = item.getEmbedded(List.of("scope", "pipelineId"), String.class);
            long oldExecution = original.get(id);
            var active = lanes.get(id);
            assertThat(item).containsEntry("cause", "MEMBER_LOSS").containsEntry("originalExecution", oldExecution)
                    .containsEntry("attempts", 1).containsEntry("successor", oldExecution + 1);

            // The replacement needs a real source batch to confirm startup. Keep that batch private
            // until the queue and connector prove which execution was admitted and where it resumed.
            Await.until(id + " to open the connector at its original acknowledged position", WAIT,
                    () -> active.offsets().contains(active.initialOffset() + 1),
                    () -> item + " offsets=" + active.offsets() + " failure=" + control.failure(id));
            assertThat(startingItem(queue).map(row -> row.get("_id"))).contains(item.get("_id"));
            var ordered = items(queue);
            assertThat(ordered.stream().filter(row -> row.containsKey("successor"))).hasSize(recovered + 1);
            assertThat(ordered.get(recovered).get("_id")).isEqualTo(item.get("_id"));
            files.cdc(active.input(), TABLE, CdcOp.INSERT, 1);
            Await.until(id + " to complete the same item and deliver the new CDC row", WAIT,
                    () -> queue.countDocuments(new Document("_id", item.get("_id")).append("state", "RECOVERED")) == 1
                            && files.fetch(active.output(), TABLE, Map.of("id", active.initialOffset() + 2)).isPresent(),
                    () -> items(queue).toString());
        }
    }

    private static void assertOnePermitInTheDurableHistory(MongoChangeStreamCursor<ChangeStreamDocument<Document>> changes,
            int expected) {
        var states = new LinkedHashMap<String, String>();
        Await.until("the queue change stream to record every completed rebuild", WAIT, () -> {
            var change = changes.tryNext();
            if (change == null) return false;
            var row = change.getFullDocument();
            if (row == null || !"MEMBER_LOSS".equals(row.getString("cause"))) return false;
            states.put(row.getEmbedded(List.of("scope", "pipelineId"), String.class), row.getString("state"));
            assertThat(states.values().stream().filter(MemberLossRebuildsPipelinesOneAtATimeIT::holdsPermit))
                    .as("overlapping committed permits at %s: %s", change.getClusterTime(), states).hasSizeLessThanOrEqualTo(1);
            return states.values().stream().filter("RECOVERED"::equals).count() == expected;
        }, states::toString);
    }

    private static List<Document> items(MongoCollection<Document> queue) {
        return queue.find(new Document("cause", "MEMBER_LOSS")).sort(new Document("enqueueSequence", 1))
                .into(new ArrayList<>());
    }

    private static Optional<Document> startingItem(MongoCollection<Document> queue) {
        var active = items(queue).stream().filter(item -> holdsPermit(item.getString("state"))).toList();
        assertThat(active).as("durable permits and rebuilds in flight").hasSizeLessThanOrEqualTo(1);
        return active.stream().filter(item -> "STARTING".equals(item.getString("state"))).findFirst();
    }

    private static boolean holdsPermit(String state) {
        return "PERMITTED".equals(state) || "STARTING".equals(state);
    }

    private static Document acknowledgement(MongoDatabase cache, String id) {
        var row = SystemCollections.DIRECT_CHANNEL_OFFSETS.on(cache).find(new Document("_id.scope.pipelineId", id)).first();
        return row == null ? null : row.getEmbedded(List.of("cursor", "sinkAcked"), Document.class);
    }

    private static boolean acknowledgedCdc(MongoDatabase cache, String id) {
        var ack = acknowledgement(cache, id);
        return ack != null && ack.getLong("sequence") > 0;
    }

    private record Lane(String id, long initialOffset, Path source, Path target, Path reads) {
        static Lane create(Path directory, int index) throws IOException {
            var root = Files.createDirectory(directory.resolve("lane-" + index));
            return new Lane("recovery_" + index, index, Files.createDirectory(root.resolve("source")),
                    Files.createDirectory(root.resolve("target")), Files.createDirectory(root.resolve("reads")));
        }

        EndpointAddress input() { return EndpointAddress.uri(source.toString()); }
        EndpointAddress output() { return EndpointAddress.uri(target.toString()); }
        Path writeHold() { return target.resolve("before-" + TABLE + "-" + (initialOffset + 2)); }

        boolean enteredHeldWrite() {
            try (var witnesses = Files.newDirectoryStream(target, "held-" + writeHold().getFileName() + "-*")) {
                return witnesses.iterator().hasNext();
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        }

        void prepare(ControlPlane control, FileEndpoints files, Map<String, String> resources, int writers) {
            String from = id + "_src";
            String to = id + "_tgt";
            var settings = Map.of("resume_offsets", "true", "read_witness", reads.toString());
            var discovery = new LinkedHashMap<String, Object>(settings);
            discovery.put("uri", source.toString());
            files.seed(input(), TABLE, SeedRows.generated(initialOffset));
            control.discoverSchema(from, E2eConnectorJar.CONNECTOR_ID, discovery);
            resources.put(from + ".tap.yml", Workspaces.cdcSourceYaml(from, source, List.of(TABLE), settings));
            resources.put(to + ".tap.yml", Workspaces.targetYaml(to, target, Map.of("hold", target.toString())));
            resources.put(id + ".tap.yml", Workspaces.pipelineYaml(id, from, to, TABLE, writers)
                    .replace("source: " + from, "source: [{ id: " + from + ", srs: false }]")
                    .replace("read_mode: snapshot_and_cdc", "read_mode: cdc_only, start_from: latest"));
        }

        List<Long> offsets() {
            var offsets = new ArrayList<Long>();
            try (var ledgers = Files.newDirectoryStream(reads, "offsets-*.tsv")) {
                for (Path ledger : ledgers) {
                    for (String line : Files.readAllLines(ledger)) {
                        String[] fields = line.split("\t");
                        if (fields.length == 4 && TABLE.equals(fields[2])) offsets.add(Long.parseLong(fields[3]));
                    }
                }
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
            return offsets;
        }
    }
}
