package io.tapstate.e2e;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.lifecycle.DesiredState;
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
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;

class ColdClusterRecoveryIT {
    private static final Duration WAIT = Duration.ofMinutes(1);

    @Test void bothMembersJoinAfterAnInterruptedHistoryUpgrade() {
        DockerGate.require();
        try (var storage = PreparedNativeStore.create();
             var client = MongoClients.create(storage.cacheUri())) {
            var schemas = SystemCollections.CACHE_SCHEMA_MIGRATIONS.on(client.getDatabase(storage.cacheDatabase()));
            var key = new Document("_id", "business");
            var settings = new MongoConnectionSettings(storage.configurationUri(), null, Duration.ofSeconds(5));
            // Commit the journal before the first page. Only a resumed migration can advance its cursor.
            class InterruptedUpgrade extends RuntimeException {}
            try (var config = MongoConfigurationDomain.openForBusinessStartup(settings, storage.clusterId());
                 var cache = MongoCacheDomain.connect(config.bindings().load().orElseThrow().cache(),
                         Duration.ofSeconds(5), "interrupted-upgrade")) {
                var original = config.bindings().cachePreparation().orElseThrow();
                config.artifacts().create(new io.tapstate.core.dsl.DslParser().parse(
                        "version: tapstate/v1\nkind: pipeline\nid: upgrade_probe\nsource: [views]\n"));
                config.requireValidationHandoffOnAdmission();
                config.prepareSrsReplicaSettings();
                cache.prepareSrsLogManagement(original.businessScope(), () -> {});
                cache.prepareSrsReplicaControls(original.businessScope(), () -> {});
                cache.prepareJoinResults(original.businessScope(), () -> {});
                org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                        config.openClusterRecoveryStorage(original, cache, () -> {
                            if ("PREPARING".equals(schemas.find(key).first().getString("phase")))
                                throw new InterruptedUpgrade();
                        })).isInstanceOf(InterruptedUpgrade.class);
            }
            var journal = schemas.find(key).first().get("clusterRecoveryPreparation", Document.class);
            assertThat(journal).containsEntry("phase", "PREPARING").containsEntry("cursor", null);
            var membership = SystemCollections.CACHE_CLUSTER_MEMBERSHIP.on(client.getDatabase(storage.cacheDatabase()));
            var both = new Document("_id", storage.clusterId()).append("phase", "COMMITTED")
                    .append("activeNodeIds", new Document("$all", List.of(TwoMemberCluster.NODE_A, TwoMemberCluster.NODE_B)));
            try (var cluster = TwoMemberCluster.startPreparedWithLoginBarrier(storage, () ->
                    Await.until("both members to publish membership before any login", WAIT,
                            () -> membership.countDocuments(both) == 1, () -> String.valueOf(membership.find().first())))) {
                assertThat(cluster.awaitBothMembers()).containsExactlyInAnyOrder(TwoMemberCluster.NODE_A, TwoMemberCluster.NODE_B);
                assertThat(schemas.find(key).first().get("clusterRecoveryPreparation", Document.class))
                        .containsEntry("phase", "READY").containsEntry("cursor", "upgrade_probe")
                        .containsEntry("operationId", journal.getString("operationId"));
            }
        }
    }

    @Test void onlyThePriorRunningPipelineGetsASuccessorAfterEveryMemberIsGone(@TempDir Path directory) throws Exception {
        DockerGate.require();
        assertTakeover(directory, null);
    }

    @Test void anExpiredSourcePositionNeverFallsForwardSilently(@TempDir Path directory) throws Exception {
        DockerGate.require();
        byte[] connector = E2eConnectorJar.forColdRecovery(directory);
        var reads = Files.createDirectory(directory.resolve("reads"));
        var holds = Files.createDirectory(directory.resolve("holds"));
        var pipeline = InitialRead.create(directory, reads, "expired", "cdc_only");
        var healthy = InitialRead.create(directory, reads, "healthy", "cdc_only");
        try (var files = new FileEndpoints(); var storage = PreparedNativeStore.create();
                var client = MongoClients.create(storage.cacheUri())) {
            var cache = client.getDatabase(storage.cacheDatabase());
            var queue = SystemCollections.CACHE_CLUSTER_RECOVERY_QUEUE.on(cache);
            var channels = SystemCollections.DIRECT_CHANNEL_OFFSETS.on(cache);
            var original = TwoMemberCluster.startPrepared(storage);
            long oldExecution;
            try (original) {
                original.awaitBothMembers();
                var control = original.first();
                control.registerConnector(E2eConnectorJar.CONNECTOR_ID, connector);
                for (var source : List.of(pipeline, healthy)) {
                    // The source's shared log can accept offset 3 before the Direct reader even opens.
                    Files.writeString(source.reads().resolve("witness-pipeline"), source.id());
                    source.start(control, files, source.equals(pipeline) ? Map.of("hold", holds.toString()) : Map.of());
                    var cursor = new Document("_id.scope.pipelineId", source.id());
                    Await.until(source.id() + " to accept its initial position", WAIT,
                            () -> witness(source.reads(), "offsets", original).contains("offsets\torders\t3"),
                            () -> control.failure(source.id()) + " " + channels.find(cursor).first());
                    files.cdc(source.sourceAddress(), "orders", CdcOp.INSERT, 1);
                    Await.until(source.id() + " to durably acknowledge its first row", WAIT,
                            () -> channels.countDocuments(new Document(cursor)
                                    .append("cursor.sinkAcked.sequence", new Document("$gt", 0L))) == 1,
                            () -> "source row 4 = " + files.fetch(source.sourceAddress(), "orders", Map.of("id", 4L))
                                    + ", Direct reads = " + witness(source.reads(), "reads", original)
                                    + ", target row 4 = " + files.fetch(source.targetAddress(), "orders", Map.of("id", 4L))
                                    + ", channels = " + channels.find(cursor).into(new ArrayList<>()));
                    assertThat(witness(source.reads(), "reads", original)).contains("tail\torders\t1");
                    assertThat(files.fetch(source.targetAddress(), "orders", Map.of("id", 4L))).isPresent();
                }
                oldExecution = control.executionGenerationOf(pipeline.id()).orElseThrow();
                original.processCarrying(TwoMemberCluster.NODE_A).kill();
                original.processCarrying(TwoMemberCluster.NODE_B).kill();
            }
            var claims = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(cache);
            var profiles = SystemCollections.CACHE_CLUSTER_EXECUTION_PROFILES.on(cache);
            Await.until("old authorities to expire before the cold start", WAIT,
                    () -> claims.countDocuments(new Document("$expr", new Document("$gt", List.of("$leaseUntil", "$$NOW")))) == 0
                            && profiles.countDocuments(new Document("$expr",
                                    new Document("$lte", List.of("$authorizationUntil", "$$NOW")))) == 1,
                    () -> String.valueOf(profiles.find().first()));
            files.cdc(pipeline.sourceAddress(), "orders", CdcOp.INSERT, 2);
            files.cdc(healthy.sourceAddress(), "orders", CdcOp.INSERT, 1);
            Files.writeString(holds.resolve("retained-from-orders"), "5");

            try (var replacements = original.restarted()) {
                replacements.awaitBothMembers();
                var outcome = new Document(scope(pipeline.id())).append("state", "REBUILD_FAILED");
                Await.until("the original cold recovery item to retain the rejection", WAIT,
                        () -> queue.countDocuments(outcome) == 1,
                        () -> queue.find(scope(pipeline.id())).first() + " " + replacements.first().failure(pipeline.id()));
                var failure = queue.find(outcome).first();
                assertThat(failure).containsEntry("originalExecution", oldExecution)
                        .containsEntry("successor", oldExecution + 1).containsEntry("attempts", 1)
                        .containsEntry("reason", io.tapstate.adapters.pdk.ConnectorError.CAPTURE_FAILED.code());
                assertThat(failure.get("reasonParams", Document.class)).satisfies(reason -> {
                    assertThat(reason).containsEntry("connector", E2eConnectorJar.CONNECTOR_ID);
                    assertThat(reason.get("detail")).asString().contains("saved offset 4", "orders", "explicitly run a full load");
                });
                assertThat(witness(pipeline.reads(), "reads", replacements)).containsExactly("expired-offset\torders\t4");
                assertThat(witness(pipeline.reads(), "offsets", replacements)).isEmpty();
                files.cdc(pipeline.sourceAddress(), "orders", CdcOp.INSERT, 1);
                files.cdc(healthy.sourceAddress(), "orders", CdcOp.INSERT, 1);
                Await.until("the healthy pipeline to recover and deliver a row produced after the rejection", WAIT,
                        () -> queue.countDocuments(new Document(scope(healthy.id())).append("state", "RECOVERED")) == 1
                                && files.fetch(healthy.targetAddress(), "orders", Map.of("id", 5L)).isPresent()
                                && files.fetch(healthy.targetAddress(), "orders", Map.of("id", 6L)).isPresent(),
                        () -> String.valueOf(queue.find(scope(healthy.id())).first()));
                assertThat(witness(healthy.reads(), "offsets", replacements)).containsExactly("offsets\torders\t4");
                assertThat(queue.find(outcome).first()).isEqualTo(failure);
                assertThat(witness(pipeline.reads(), "reads", replacements)).containsExactly("expired-offset\torders\t4");
                assertThat(witness(pipeline.reads(), "offsets", replacements)).isEmpty();
                assertThat(replacements.first().executionGenerationOf(pipeline.id())).contains(oldExecution + 1);
                assertThat(files.count(pipeline.targetAddress(), "orders")).isEqualTo(1);
            }
        }
    }

    static void assertTakeover(Path directory, Path release) throws Exception {
        byte[] connector = E2eConnectorJar.forColdRecovery(directory);
        Path source = Files.createDirectories(directory.resolve("source"));
        Path target = Files.createDirectories(directory.resolve("target"));
        Path stoppedTarget = Files.createDirectories(directory.resolve("stopped-target"));
        Path reads = Files.createDirectories(directory.resolve("reads"));
        Path holds = Files.createDirectories(directory.resolve("holds"));
        Path hold = Files.createFile(holds.resolve("read-orders"));
        Path snapshotOffsetHold = Files.createFile(holds.resolve("offset"));
        Path cdcHolds = Files.createDirectories(directory.resolve("cdc-holds"));
        Path cdcHold = Files.createFile(cdcHolds.resolve("offset"));
        var snapshot = InitialRead.create(directory, reads, "pending_snapshot", "snapshot_and_cdc");
        var cdcOnly = InitialRead.create(directory, reads, "pending_cdc", "cdc_only");
        var stoppedBeforeScan = InitialRead.create(directory, reads, "stopped_before_scan", "cdc_only");
        // A saved Source can start its own shared log even when the Pipeline reads directly.
        // Keep those callbacks blocked too, but separate their markers and Direct read ledgers.
        Files.writeString(holds.resolve("witness-pipeline"), snapshot.id());
        Files.writeString(cdcHolds.resolve("witness-pipeline"), cdcOnly.id());
        for (var direct : List.of(cdcOnly, stoppedBeforeScan))
            Files.writeString(direct.reads().resolve("witness-pipeline"), direct.id());
        var input = EndpointAddress.uri(source.toString());
        var output = EndpointAddress.uri(target.toString());

        try (var files = new FileEndpoints();
                var storage = release == null ? PreparedNativeStore.create() : PreparedNativeStore.createFromRelease(release, directory);
                var client = MongoClients.create(storage.cacheUri())) {
            var cache = client.getDatabase(storage.cacheDatabase());
            var version = SystemCollections.CACHE_SCHEMA_MIGRATIONS.on(cache);
            var queue = SystemCollections.CACHE_CLUSTER_RECOVERY_QUEUE.on(cache);
            var profile = SystemCollections.CACHE_CLUSTER_EXECUTION_PROFILES.on(cache);
            var chains = SystemCollections.SRS_CHAINS.on(cache);
            var states = SystemCollections.CACHE_PIPELINE_STATE.on(cache);
            var intents = SystemCollections.PIPELINE_INTENTS.on(client.getDatabase(storage.configurationDatabase()));
            var acceptedBatch = new Document("checkpoint.sequence", new Document("$gt", 0L));
            var intentionallyStopped = new Document("scope.pipelineId", "stopped");
            var running = new Document("scope.pipelineId", "running");
            var stoppedId = new Document("_id", "stopped");
            var lease = Duration.ofSeconds(12);
            var originals = release == null ? TwoMemberCluster.startPrepared(storage, lease)
                    : TwoMemberCluster.startReleased(storage, lease, release);
            long previous;
            long stoppedExecution;
            long beforeScanExecution;
            Document stoppedState;
            Document stoppedIntent;
            Map<InitialRead, Long> initialReads = new LinkedHashMap<>();
            try (originals) {
                originals.awaitBothMembers();
                assertThat(version.find(new Document("_id", "business")).first())
                        .containsEntry("installedVersion", release == null ? 3 : 1);
                var control = originals.first();
                control.registerConnector(E2eConnectorJar.CONNECTOR_ID, connector);
                files.seed(input, "orders", SeedRows.generated(12));
                var sourceSettings = Map.of("resume_offsets", "true", "read_witness", reads.toString());
                control.discoverSchema("src", E2eConnectorJar.CONNECTOR_ID, Map.of(
                        "uri", source.toString(), "resume_offsets", "true", "read_witness", reads.toString()));
                control.apply(Map.of("source.tap.yml", Workspaces.cdcSourceYaml("src", source, List.of("orders"), sourceSettings),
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
                Await.until("the original snapshot to be durably complete", Duration.ofMinutes(1),
                        () -> control.initialLoad("running").filter(load -> "STREAMING".equals(load.get("phase"))).isPresent(),
                        () -> control.initialLoad("running").toString());
                files.cdc(input, "orders", CdcOp.INSERT, 1);
                Await.until("the original CDC batch to land and publish its position", Duration.ofMinutes(1),
                        () -> files.count(output, "orders") == 13 && chains.countDocuments(acceptedBatch) == 1,
                        () -> "rows = " + files.count(output, "orders") + ", checkpoints = " + chains.countDocuments(acceptedBatch));
                previous = control.executionGenerationOf("running").orElseThrow();
                stoppedExecution = control.executionGenerationOf("stopped").orElseThrow();
                stoppedState = states.find(stoppedId).projection(new Document("runtimeWriteFence", 0)).first();
                stoppedIntent = intents.find(stoppedId).first();
                if (release == null) {
                    Await.until("the original generation to record its bootstrap readiness", WAIT,
                            () -> profile.find(new Document("profileGeneration", 1L)
                                    .append("bootstrapReadyGeneration", 1L)).first() != null,
                            () -> "profile = " + profile.find().first());
                }
                snapshot.start(control, files, Map.of("hold", holds.toString()));
                Await.until("the snapshot pipeline to ask for its initial position", WAIT,
                        () -> held(holds, "held-offset-", originals), () -> "state = " + control.state(snapshot.id()));
                var snapshotExecution = control.executionGenerationOf(snapshot.id()).orElseThrow();
                var membership = new Document("pipelineId", snapshot.id()).append("sourceId", snapshot.sourceId())
                        .append("commandFence.executionGeneration", snapshotExecution).append("detached", false);
                assertThat(chainFor(cache, membership)).containsEntry("checkpoint", null);
                assertThat(control.membersCarryingPartOf(snapshot.id())).isEmpty();
                Files.delete(snapshotOffsetHold);
                cdcOnly.start(control, files, Map.of("hold", cdcHolds.toString()));
                for (var pipeline : List.of(snapshot, cdcOnly)) {
                    Await.until(pipeline.id() + " to be RUNNING before shutdown", WAIT,
                            () -> control.state(pipeline.id()).filter(PipelineState.RUNNING::equals).isPresent(),
                            () -> "state = " + control.state(pipeline.id()) + ", failure = " + control.failure(pipeline.id()));
                    assertThat(files.count(pipeline.targetAddress(), "orders")).isZero();
                    initialReads.put(pipeline, control.executionGenerationOf(pipeline.id()).orElseThrow());
                }
                if (release == null) {
                    var occupancy = SystemCollections.CACHE_CLUSTER_CAPACITY_OCCUPANCY.on(cache);
                    var prior = new LinkedHashMap<String, Long>();
                    prior.put("running", previous);
                    initialReads.forEach((pipeline, generation) -> prior.put(pipeline.id(), generation));
                    for (var execution : prior.entrySet()) {
                        var filter = scope(execution.getKey());
                        Await.until(execution.getKey() + " to persist native RUNNING for its original execution", WAIT,
                                () -> occupancy.find(new Document(filter)
                                        .append("nativeRunning.executionGeneration", execution.getValue())).first() != null,
                                () -> String.valueOf(occupancy.find(filter).first()));
                    }
                } else {
                    for (var pipeline : List.of("running", snapshot.id(), cdcOnly.id())) {
                        Await.until(pipeline + " to have a live native job on the released servers", WAIT,
                                () -> !control.membersCarryingPartOf(pipeline).isEmpty(),
                                () -> "state = " + control.state(pipeline) + ", failure = " + control.failure(pipeline));
                    }
                }
                assertThat(initialReads.get(snapshot)).isEqualTo(snapshotExecution);
                assertThat(chainFor(cache, membership).get("checkpoint", Document.class))
                        .containsEntry("sequence", SourceOrder.SNAPSHOT_SEQ);
                assertThat(held(holds, "held-read-orders-", originals)).isTrue();
                assertThat(held(cdcHolds, "held-offset-", originals)).isTrue();
                assertThat(witness(snapshot.reads(), "reads", originals)).isEmpty();
                assertThat(witness(cdcOnly.reads(), "offsets", originals)).isEmpty();
                Document direct = SystemCollections.DIRECT_CHANNEL_OFFSETS.on(cache)
                        .find(new Document("_id.scope.pipelineId", cdcOnly.id())).first();
                assertThat(direct).as("the running pure CDC job owns a direct capture window").isNotNull();
                assertThat(direct.get("current", Document.class)).containsEntry("anchor", null).containsEntry("recordedThrough", 0L);
                assertThat(direct.get("cursor", Document.class)).containsEntry("sinkAcked", null).containsEntry("cdcStartPosition", null);
                stoppedBeforeScan.start(control, files, Map.of());
                var beforeScanAck = new Document("_id.scope.pipelineId", stoppedBeforeScan.id())
                        .append("cursor.sinkAcked.sequence", new Document("$gt", 0L));
                Await.until("the additional original CDC job to open its source", WAIT,
                        () -> witness(stoppedBeforeScan.reads(), "offsets", originals).contains("offsets\torders\t3"),
                        () -> control.failure(stoppedBeforeScan.id()).toString());
                files.cdc(stoppedBeforeScan.sourceAddress(), "orders", CdcOp.INSERT, 1);
                var directOffsets = SystemCollections.DIRECT_CHANNEL_OFFSETS.on(cache);
                Await.until("the additional original CDC job to run with a durable position", WAIT,
                        () -> control.state(stoppedBeforeScan.id()).filter(PipelineState.RUNNING::equals).isPresent()
                                && directOffsets.countDocuments(beforeScanAck) == 1,
                        () -> control.failure(stoppedBeforeScan.id()).toString());
                beforeScanExecution = control.executionGenerationOf(stoppedBeforeScan.id()).orElseThrow();
                originals.processCarrying(TwoMemberCluster.NODE_A).kill();
                originals.processCarrying(TwoMemberCluster.NODE_B).kill();
            }

            var claims = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(cache);
            var live = new Document("$expr", new Document("$gt", List.of("$leaseUntil", "$$NOW")));
            Await.until("every retained workload authorization to expire", Duration.ofMinutes(1),
                    () -> claims.countDocuments(live) == 0 && (release != null || profile.find(
                            new Document("$expr", new Document("$lte", List.of("$authorizationUntil", "$$NOW")))).first() != null),
                    () -> "live retained claims = " + claims.countDocuments(live));
            files.cdc(input, "orders", CdcOp.INSERT, 1);

            long stoppedIntentRevision;
            try (var configuration = MongoConfigurationDomain.open(new MongoConnectionSettings(storage.configurationUri(),
                    null, Duration.ofSeconds(5)), storage.clusterId())) {
                // Publish through the normal CONFIG intent CAS while no process can sample the prior RUNNING intent.
                var writer = configuration.intents();
                var old = writer.load(stoppedBeforeScan.id()).orElseThrow();
                assertThat(old.desired().targetState()).isEqualTo(PipelineState.RUNNING);
                var stop = new DesiredState(stoppedBeforeScan.id(), PipelineState.STOPPED, old.desired().revision());
                assertThat(writer.compareAndSet(old.scope(), old.intentRevision(), stop)).isTrue();
                stoppedIntentRevision = writer.load(stoppedBeforeScan.id()).orElseThrow().intentRevision();
                assertThat(stoppedIntentRevision).isEqualTo(old.intentRevision() + 1);
            }
            files.cdc(stoppedBeforeScan.sourceAddress(), "orders", CdcOp.INSERT, 1);

            Files.delete(hold);
            Files.delete(cdcHold);
            for (var pipeline : initialReads.keySet()) files.cdc(pipeline.sourceAddress(), "orders", CdcOp.INSERT, 1);
            long replacementGeneration = release == null ? 2L : 1L;
            try (var replacements = originals.restarted(() -> {
                var liveNodes = new Document(live).append("_id.resourceType", "NODE_SESSION");
                Await.until("only the first replacement's node lease to be live", WAIT,
                        () -> claims.countDocuments(liveNodes) == 1, () -> "live node leases = " + claims.countDocuments(liveNodes));
                assertThat(profile.find().first()).containsEntry("profileGeneration", replacementGeneration)
                        .doesNotContainKey("bootstrapReadyGeneration");
                assertThat(queue.countDocuments(new Document("state",
                        new Document("$in", List.of("PERMITTED", "STARTING"))))).isZero();
                assertThat(queue.countDocuments(new Document("successor", new Document("$exists", true)))).isZero();
            })) {
                replacements.awaitBothMembers();
                var control = replacements.first();
                deliverFirstLiveChanges(files, replacements, queue, initialReads);
                Await.until("the original position to carry the offline change", Duration.ofMinutes(2),
                        () -> files.count(output, "orders") == 14,
                        () -> "rows = " + files.count(output, "orders") + ", queue = " + queue.find(running).first()
                                + ", failure = " + control.failure("running"));
                Await.until("the successor to record matching startup evidence", Duration.ofMinutes(1),
                        () -> queue.find(new Document(running).append("state", "RECOVERED")).first() != null,
                        () -> "queue = " + queue.find(running).first());
                assertThat(profile.find().first()).containsEntry("profileGeneration", replacementGeneration)
                        .containsEntry("bootstrapReadyGeneration", replacementGeneration);
                assertThat(version.find(new Document("_id", "business")).first()).containsEntry("installedVersion", 3);
                var replayed = new java.util.ArrayList<String>();
                for (String node : List.of(TwoMemberCluster.NODE_A, TwoMemberCluster.NODE_B)) {
                    var ledger = reads.resolve("reads-" + replacements.processCarrying(node).pid() + ".tsv");
                    if (Files.exists(ledger)) replayed.addAll(Files.readAllLines(ledger));
                }
                assertThat(replayed.stream().map(line -> line.substring(line.indexOf('	') + 1)))
                        .containsExactly("tail	orders	1");
                assertThat(queue.find(running).first()).containsEntry("cause", "FULL_CLUSTER_RESTART")
                        .containsEntry("originalExecution", previous).containsEntry("successor", previous + 1)
                        .containsEntry("attempts", 1);
                assertThat(queue.find(intentionallyStopped).first()).containsEntry("state", "IDLE");
                assertThat(control.state("stopped")).contains(PipelineState.STOPPED);
                assertThat(control.executionGenerationOf("stopped")).contains(stoppedExecution);
                assertThat(states.find(stoppedId).projection(new Document("runtimeWriteFence", 0)).first()).isEqualTo(stoppedState);
                assertThat(intents.find(stoppedId).first()).isEqualTo(stoppedIntent);
                assertThat(witness(reads, "offsets", replacements)).containsExactly("offsets\torders\t13");

                assertThat(witness(snapshot.reads(), "reads", replacements)).contains("snapshot\torders\t4");
                for (var entry : initialReads.entrySet()) {
                    var pipeline = entry.getKey();
                    long original = entry.getValue();
                    assertThat(queue.find(scope(pipeline.id())).first()).containsEntry("state", "RECOVERED")
                            .containsEntry("cause", "FULL_CLUSTER_RESTART").containsEntry("originalExecution", original)
                            .containsEntry("successor", original + 1).containsEntry("attempts", 1);
                    assertThat(witness(pipeline.reads(), "offsets", replacements))
                            .containsExactly("offsets\torders\t" + (pipeline == snapshot ? 3 : 4));
                    assertThat(files.count(pipeline.targetAddress(), "orders")).isEqualTo(pipeline == snapshot ? 5 : 1);
                    assertThat(files.fetch(pipeline.targetAddress(), "orders", Map.of("id", 5L))).isPresent();
                    assertThat(control.executionGenerationOf(pipeline.id())).contains(original + 1);
                }
                assertThat(witness(cdcOnly.reads(), "reads", replacements)).containsExactly("tail\torders\t1");
                Await.until("the STOP intent committed before scanning to converge", WAIT,
                        () -> control.state(stoppedBeforeScan.id()).filter(PipelineState.STOPPED::equals).isPresent(),
                        () -> control.state(stoppedBeforeScan.id()).toString());
                assertThat(queue.find(scope(stoppedBeforeScan.id())).first()).doesNotContainKeys("cause", "successor", "attempts");
                assertThat(control.executionGenerationOf(stoppedBeforeScan.id())).contains(beforeScanExecution);
                assertThat(witness(stoppedBeforeScan.reads(), "reads", replacements)).isEmpty();
                assertThat(witness(stoppedBeforeScan.reads(), "offsets", replacements)).isEmpty();
                assertThat(files.count(stoppedBeforeScan.targetAddress(), "orders")).isEqualTo(1);
                try (var configuration = MongoConfigurationDomain.open(new MongoConnectionSettings(storage.configurationUri(),
                        null, Duration.ofSeconds(5)), storage.clusterId())) {
                    var held = configuration.intents().load(stoppedBeforeScan.id()).orElseThrow();
                    assertThat(held.intentRevision()).isEqualTo(stoppedIntentRevision);
                    assertThat(held.desired().targetState()).isEqualTo(PipelineState.STOPPED);
                }
            }
        }
    }
    private static Document scope(String pipeline) {
        return new Document("scope.pipelineId", pipeline);
    }

    private static boolean held(Path directory, String prefix, TwoMemberCluster cluster) {
        return List.of(TwoMemberCluster.NODE_A, TwoMemberCluster.NODE_B).stream()
                .anyMatch(node -> Files.exists(directory.resolve(prefix + cluster.processCarrying(node).pid())));
    }

    private static Document chainFor(MongoDatabase cache, Document membership) {
        var consumer = SystemCollections.SRS_CONSUMERS.on(cache).find(membership).first();
        assertThat(consumer).as("capture consumer for %s", membership).isNotNull();
        return SystemCollections.SRS_CHAINS.on(cache)
                .find(new Document("_id", consumer.get("_id", Document.class).getString("chain"))).first();
    }

    private static List<String> witness(Path directory, String type, TwoMemberCluster cluster) {
        var result = new ArrayList<String>();
        for (String node : List.of(TwoMemberCluster.NODE_A, TwoMemberCluster.NODE_B)) {
            var ledger = directory.resolve(type + "-" + cluster.processCarrying(node).pid() + ".tsv");
            try {
                if (Files.exists(ledger)) Files.readAllLines(ledger).stream()
                        .map(line -> line.substring(line.indexOf('\t') + 1)).forEach(result::add);
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        }
        return result;
    }

    private static void deliverFirstLiveChanges(FileEndpoints files, TwoMemberCluster replacements,
            MongoCollection<Document> queue, Map<InitialRead, Long> pipelines) {
        var awaitingFirstBatch = new LinkedHashSet<>(pipelines.keySet());
        // Either source can take the sole recovery permit first. Release each as soon as it accepts a position.
        Await.until("both recovered readers to prove startup and deliver their first live CDC row", Duration.ofMinutes(2), () -> {
            awaitingFirstBatch.removeIf(pipeline -> {
                if (witness(pipeline.reads(), "offsets", replacements).isEmpty()) return false;
                // The CSV tail can accept its offset before the snapshot reads the source file.
                if ("snapshot_and_cdc".equals(pipeline.mode()) && witness(pipeline.reads(), "reads", replacements).stream()
                        .noneMatch(read -> read.startsWith("snapshot\torders\t"))) return false;
                files.cdc(pipeline.sourceAddress(), "orders", CdcOp.INSERT, 1);
                return true;
            });
            return pipelines.keySet().stream().allMatch(pipeline -> {
                var row = queue.find(scope(pipeline.id())).first();
                if (row != null && row.containsKey("cause") && !"FULL_CLUSTER_RESTART".equals(row.getString("cause")))
                    throw new AssertionError(pipeline.id() + " was not admitted as a cold takeover: " + row);
                return row != null && ("REBUILD_FAILED".equals(row.getString("state"))
                        || "RECOVERED".equals(row.getString("state"))
                        && files.fetch(pipeline.targetAddress(), "orders", Map.of("id", 5L)).isPresent());
            });
        }, () -> pipelines.keySet().stream().map(pipeline ->
                pipeline.id() + ": " + queue.find(scope(pipeline.id())).first() + ", " + replacements.first().failure(pipeline.id())
                        + ", offsets = " + witness(pipeline.reads(), "offsets", replacements)
                        + ", reads = " + witness(pipeline.reads(), "reads", replacements)).toList().toString());
    }

    record InitialRead(String id, String mode, Path source, Path target, Path reads) {
        static InitialRead create(Path directory, Path reads, String id, String mode) throws IOException {
            return new InitialRead(id, mode, Files.createDirectory(directory.resolve(id + "-source")),
                    Files.createDirectory(directory.resolve(id + "-target")), Files.createDirectory(reads.resolve(id)));
        }

        String sourceId() { return id + "_src"; }
        EndpointAddress sourceAddress() { return EndpointAddress.uri(source.toString()); }
        EndpointAddress targetAddress() { return EndpointAddress.uri(target.toString()); }

        void start(ControlPlane control, FileEndpoints files, Map<String, String> settings) {
            var config = new LinkedHashMap<>(settings);
            config.put("resume_offsets", "true");
            config.put("read_witness", reads.toString());
            var discovery = new LinkedHashMap<String, Object>(config);
            discovery.put("uri", source.toString());
            files.seed(sourceAddress(), "orders", SeedRows.generated(3));
            String from = sourceId();
            String to = id + "_tgt";
            var pipeline = Workspaces.pipelineYaml(id, from, to, "orders", 2)
                    .replace("read_mode: snapshot_and_cdc", "read_mode: " + mode + ", start_from: latest");
            if ("cdc_only".equals(mode)) {
                pipeline = pipeline.replace("source: " + from, "source: [{ id: " + from + ", srs: false }]");
            }
            control.discoverSchema(from, E2eConnectorJar.CONNECTOR_ID, discovery);
            control.apply(Map.of("source.tap.yml", Workspaces.cdcSourceYaml(from, source, List.of("orders"), config),
                    "target.tap.yml", Workspaces.targetYaml(to, target),
                    "pipeline.tap.yml", pipeline));
            control.lifecycle(id, LifecycleVerb.START);
        }
    }
}
