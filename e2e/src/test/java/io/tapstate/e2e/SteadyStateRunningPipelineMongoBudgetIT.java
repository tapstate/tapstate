package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.testsupport.DockerGate;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.locks.LockSupport;
import org.bson.Document;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Steady-state running pipelines sharing an SRS capture batch multi-pipeline CONFIG actuation reads
 * and avoid redundant 1s model-reclaim write transactions while preserving live CDC delivery.
 */
class SteadyStateRunningPipelineMongoBudgetIT {

    private static final String TABLE = "orders";
    private static final long SEEDED_ROWS = 3;
    private static final String SOURCE_ID = "budget_src";

    @BeforeAll
    static void requireDocker() {
        DockerGate.require();
    }

    @Test
    void steadyStateSharedSrsPipelinesBatchConfigActuationAndSkipIdleModelReclaim(@TempDir Path directory) throws Exception {
        byte[] connector = Files.readAllBytes(E2eConnectorJar.buildInto(directory));
        Path source = Files.createDirectories(directory.resolve("src"));
        Path first = Files.createDirectories(directory.resolve("tgt-1"));
        Path second = Files.createDirectories(directory.resolve("tgt-2"));
        try (FileEndpoints files = new FileEndpoints()) {
            EndpointAddress src = EndpointAddress.uri(source.toString());
            EndpointAddress firstTarget = EndpointAddress.uri(first.toString());
            EndpointAddress secondTarget = EndpointAddress.uri(second.toString());
            files.seed(src, TABLE, SeedRows.generated(SEEDED_ROWS));

            try (PreparedNativeStore storage = PreparedNativeStore.create();
                 ServerHandle server = Tiers.IN_PROCESS.launch(storage);
                 var client = MongoClients.create(storage.configurationUri())) {
                ControlPlane control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                control.registerConnector(E2eConnectorJar.CONNECTOR_ID, connector);
                control.discoverSchema(SOURCE_ID, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));

                Map<String, String> resources = new LinkedHashMap<>();
                resources.put(SOURCE_ID + ".tap.yml", Workspaces.cdcSourceYaml(SOURCE_ID, source));
                resources.put("budget_tgt_1.tap.yml", Workspaces.targetYaml("budget_tgt_1", first));
                resources.put("budget_tgt_2.tap.yml", Workspaces.targetYaml("budget_tgt_2", second));
                resources.put("budget_pipe_1.tap.yml", sharedPipeline("budget_pipe_1", "budget_tgt_1"));
                resources.put("budget_pipe_2.tap.yml", sharedPipeline("budget_pipe_2", "budget_tgt_2"));
                control.apply(resources);

                start(control, "budget_pipe_1");
                Await.until("first pipeline initial load", () -> files.count(firstTarget, TABLE) >= SEEDED_ROWS,
                        () -> "rows at first = " + files.count(firstTarget, TABLE));
                start(control, "budget_pipe_2");
                Await.until("second pipeline initial load", () -> files.count(secondTarget, TABLE) >= SEEDED_ROWS,
                        () -> "rows at second = " + files.count(secondTarget, TABLE));

                MongoDatabase configDb = client.getDatabase(storage.configurationDatabase());
                MongoDatabase cacheDb = client.getDatabase(storage.cacheDatabase());

                // Wait until both consumers finish initial load and the initial retention/reclaim pass settles.
                awaitRetentionSettled(cacheDb);
                long fencedModelWritesBefore = captureFencedModelWrites(cacheDb);
                resetProfile(configDb, cacheDb);
                try {
                    pause(Duration.ofSeconds(7));
                } finally {
                    disableProfile(configDb, cacheDb);
                }
                long fencedModelWritesAfter = captureFencedModelWrites(cacheDb);

                long batchedConfigActuations = countBatchedConfigActuations(configDb);
                long srsChainUpdates = countUpdates(cacheDb, SystemCollections.SRS_CHAINS.collectionName());
                long cacheIdentityControlReads = countCacheControlReads(cacheDb);

                assertThat(batchedConfigActuations)
                        .as("multi-pipeline periodic scans batch CONFIG actuation reads")
                        .isGreaterThanOrEqualTo(2);
                assertThat(fencedModelWritesAfter - fencedModelWritesBefore)
                        .as("settled steady-state shared SRS does not run 1s reclaim write transactions")
                        .isZero();
                assertThat(srsChainUpdates)
                        .as("settled steady-state shared SRS does not rewrite srs_chains every second")
                        .isLessThanOrEqualTo(3);
                assertThat(cacheIdentityControlReads)
                        .as("steady-state shared SRS backs off unchanged retentionSnapshot polling")
                        .isLessThanOrEqualTo(4);

                assertThat(boundsDocument(cacheDb, "srs-log-tail:")).containsEntry("trimmedThrough", -1L);
                assertThat(SystemCollections.SRS_EVENTS.on(cacheDb).countDocuments())
                        .isEqualTo(boundsDocument(cacheDb, "srs-log-bounds:").getLong("largestSequence") + 1);

                // Verify live CDC delivery across both shared pipelines remains intact after steady-state idling.
                files.cdc(src, TABLE, CdcOp.INSERT, 1);
                Await.until("CDC reaches first target", () -> files.count(firstTarget, TABLE) >= SEEDED_ROWS + 1,
                        () -> "rows at first = " + files.count(firstTarget, TABLE));
                Await.until("CDC reaches second target", () -> files.count(secondTarget, TABLE) >= SEEDED_ROWS + 1,
                        () -> "rows at second = " + files.count(secondTarget, TABLE));
            }
        }
    }

    private static void start(ControlPlane control, String pipeline) {
        control.lifecycle(pipeline, LifecycleVerb.START);
        Await.until(pipeline + " to run", Duration.ofMinutes(1),
                () -> control.state(pipeline).filter(PipelineState.RUNNING::equals).isPresent(),
                () -> String.valueOf(control.state(pipeline)));
    }

    private static String sharedPipeline(String id, String targetId) {
        return """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source:
                  - { id: %s }
                settings: { read_mode: snapshot_and_cdc }
                transforms:
                  - { id: %s_step, from: [ %s ], type: filter, expr: "op != 'x'" }
                serve:
                  from: %s_step
                  sync:
                    - source: %s
                """.formatted(id, SOURCE_ID, id, TABLE, id, targetId);
    }

    /** The test's single ring keeps its largest sequence in one document and its retired prefix in another. */
    private static Document boundsDocument(MongoDatabase cacheDb, String idPrefix) {
        return SystemCollections.SRS_LOG_BOUNDS.on(cacheDb)
                .find(new Document("_id", new Document("$regex", "^" + idPrefix))).first();
    }

    private static void awaitRetentionSettled(MongoDatabase cacheDb) {
        var offsets = SystemCollections.CACHE_SRS_CONSUMER_OFFSETS.on(cacheDb);
        Await.until("both pipelines to acknowledge the same durable tail", Duration.ofSeconds(30), () -> {
            var bounds = boundsDocument(cacheDb, "srs-log-bounds:");
            if (bounds == null || bounds.getLong("largestSequence") < 0) return false;
            var floor = new Document("table", TABLE).append("sequence", bounds.getLong("largestSequence"));
            return offsets.countDocuments(new Document("ringDoneThrough", new Document("$elemMatch", floor))) == 2
                    && captureFencedModelWrites(cacheDb) > 0;
        }, () -> "consumer progress = " + offsets.find().into(new java.util.ArrayList<>()));
        long previous = captureFencedModelWrites(cacheDb);
        long deadline = System.nanoTime() + Duration.ofSeconds(25).toNanos();
        while (System.nanoTime() < deadline) {
            pause(Duration.ofMillis(2500));
            long current = captureFencedModelWrites(cacheDb);
            if (current == previous) return;
            previous = current;
        }
        throw new AssertionError("shared SRS fencedModelWrites never settled; last = " + previous);
    }

    private static void pause(Duration duration) {
        long deadline = System.nanoTime() + duration.toNanos();
        while (true) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0L) return;
            LockSupport.parkNanos(remaining);
            if (Thread.currentThread().isInterrupted()) {
                throw new IllegalStateException("Interrupted while waiting for steady-state window");
            }
        }
    }

    private static long captureFencedModelWrites(MongoDatabase cacheDb) {
        long total = 0;
        for (var doc : SystemCollections.CACHE_WORKLOAD_CLAIMS.on(cacheDb)
                .find(new Document("_id.resourceType", "CAPTURE"))) {
            Object writes = doc.get("fencedModelWrites");
            if (writes instanceof Number number) total += number.longValue();
        }
        return total;
    }

    private static void resetProfile(MongoDatabase... databases) {
        for (var db : databases) {
            db.runCommand(new Document("profile", 0));
            db.getCollection("system.profile").drop();
            db.runCommand(new Document("profile", 2));
        }
    }

    private static void disableProfile(MongoDatabase... databases) {
        for (var db : databases) {
            db.runCommand(new Document("profile", 0));
        }
    }

    private static long countBatchedConfigActuations(MongoDatabase configDb) {
        String clusterIdentity = SystemCollections.CONFIG_CLUSTER_IDENTITY.collectionName();
        String intents = SystemCollections.PIPELINE_INTENTS.collectionName();
        long count = 0;
        for (var entry : configDb.getCollection("system.profile").find(new Document("op", "command"))) {
            var command = entry.get("command", Document.class);
            if (command == null || !clusterIdentity.equals(command.get("aggregate"))) continue;
            var pipeline = command.getList("pipeline", Document.class);
            if (pipeline != null && pipeline.stream().anyMatch(stage -> {
                var lookup = stage.get("$lookup", Document.class);
                return lookup != null && intents.equals(lookup.get("from"));
            })) {
                count++;
            }
        }
        return count;
    }

    private static long countUpdates(MongoDatabase db, String collection) {
        String ns = db.getName() + "." + collection;
        long count = 0;
        for (var ignored : db.getCollection("system.profile")
                .find(new Document("op", "update").append("ns", ns))) {
            count++;
        }
        return count;
    }

    private static long countCacheControlReads(MongoDatabase cacheDb) {
        String identity = SystemCollections.CACHE_IDENTITY.collectionName();
        long count = 0;
        for (var entry : cacheDb.getCollection("system.profile").find(new Document("op", "command"))) {
            var command = entry.get("command", Document.class);
            if (command == null || !identity.equals(command.get("aggregate"))) continue;
            var pipeline = command.getList("pipeline", Document.class);
            if (pipeline != null && pipeline.stream().anyMatch(stage -> {
                var lookup = stage.get("$lookup", Document.class);
                return lookup != null
                        && SystemCollections.SRS_CHAINS.collectionName().equals(lookup.get("from"))
                        && "chain".equals(lookup.get("as"));
            })) {
                count++;
            }
        }
        return count;
    }
}
