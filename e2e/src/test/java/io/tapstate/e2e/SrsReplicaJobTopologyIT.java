package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.hazelcast.core.Hazelcast;
import com.hazelcast.jet.Job;
import com.hazelcast.jet.core.JobStatus;
import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnection;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.spi.store.SrsReplicaSettingsStore.Identity;
import io.tapstate.spi.store.SrsReplicaSettingsStore.KeyKind;
import io.tapstate.spi.store.SrsReplicaSettingsStore.RowKey;
import io.tapstate.testsupport.DockerGate;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.junit.jupiter.api.Test;

class SrsReplicaJobTopologyIT {
    private static final Duration WAIT = Duration.ofSeconds(45);
    private static final String SOURCE = "topology_source";
    private static final List<String> TABLES = List.of("orders", "items");

    @Test
    void oneInitiallyAdmittedSourceStartsOneReplicaCopyJobForItsTables() throws Exception {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        String database = "srs_replica_job_topology_t5";
        String uri = SharedMongo.replicaSetUrl(database);
        try (var storage = PreparedNativeStore.create().retainingConnectorDirectory();
                var mongo = MongoClients.create(uri)) {
            for (String table : List.of("orders", "items", "late")) {
                var rows = mongo.getDatabase(database).getCollection(table);
                rows.drop();
                rows.insertOne(new Document("_id", 1).append("name", table));
            }
            String capture;
            var placementsBeforeRestart = new LinkedHashMap<String, Document>();
            try (var server = Tiers.IN_PROCESS.launch(storage)) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                control.apply(Map.of(SOURCE + ".tap.yml", """
                        version: tapstate/v1
                        kind: source
                        id: %s
                        connector: mongodb
                        config: { uri: "%s", database: %s }
                        mode: cdc
                        tables: [orders, items, late]
                        """.formatted(SOURCE, uri, database)));
                control.discoverSchema(SOURCE, "mongodb", Map.of("uri", uri, "database", database));
                capture = (String) control.srsDetails(SOURCE, "").get("capture");
                Await.until("saved Source capture prepared before the first replica job", WAIT,
                        () -> control.sourceResponse("GET", "/api/sources/" + SOURCE
                                + "/srs/replicas/orders?capture=" + capture, Map.of(), null).statusCode() == 200,
                        () -> control.srsDetails(SOURCE, "").toString());
            }

            // Both table intents predate the first replica job. A just-added table has no reason to form a new job here.
            try (var configuration = MongoConfigurationDomain.openExisting(
                    new MongoConnectionSettings(storage.configurationUri(), null, Duration.ofSeconds(5)))) {
                var settings = configuration.srsReplicaSettings();
                for (String table : TABLES) {
                    var id = new Identity(SOURCE, capture, database, "", table);
                    assertThat(settings.compareAndSave(id, settings.configurationRevision(), true,
                            new RowKey(KeyKind.DISCOVERED, List.of("_id")))).isPresent();
                }
            }

            try (var server = Tiers.IN_PROCESS.launch(storage);
                    var cache = MongoClients.create(storage.cacheUri())) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                for (String table : TABLES) {
                    Await.until("replica " + table + " to build from the saved request", WAIT, () ->
                            "READY".equals(control.srsDetails(SOURCE, "/replicas/" + table + "?capture=" + capture).get("state")),
                            () -> control.srsDetails(SOURCE, "/replicas/" + table + "?capture=" + capture).toString());
                }
                var jobs = replicaJobs(storage);
                assertThat(jobs).as("running replica Copy Jobs for initially admitted tables %s", TABLES).hasSize(1);
                var controls = SystemCollections.SRS_REPLICA_CONTROL.on(cache.getDatabase(storage.cacheDatabase()));
                var orders = new Document("_id.sourceId", SOURCE).append("_id.table", "orders");
                var items = new Document("_id.sourceId", SOURCE).append("_id.table", "items");
                var original = controls.find(orders).first();
                var independent = controls.find(items).first();
                assertThat(original).containsEntry("formatVersion", 2);
                assertThat(original.getString("homeJob")).isEqualTo(independent.getString("homeJob"));
                assertIdleControlReads(cache.getDatabase(storage.cacheDatabase()), control.clusterMembers().getFirst().bootId(),
                        List.of(original.get("_id", Document.class), independent.get("_id", Document.class)));
                var details = control.srsDetails(SOURCE, "/replicas/orders?capture=" + capture);
                var rebuild = control.sourceResponse("POST", "/api/sources/" + SOURCE + "/srs/replicas/orders/rebuild?capture=" + capture,
                        Map.of("expectedKeyVersion", details.get("keyVersion"), "expectedGeneration", details.get("generation"),
                                "configurationRevision", details.get("configurationRevision")), null);
                assertThat(rebuild.statusCode()).as(rebuild.body()).isEqualTo(200);
                mongo.getDatabase(database).getCollection("orders")
                        .insertOne(new Document("_id", 2).append("name", "during-rebuild"));
                mongo.getDatabase(database).getCollection("items")
                        .insertOne(new Document("_id", 2).append("name", "independent"));
                Await.until("rebuilt orders authority to return to the original Job", WAIT, () -> {
                    var current = controls.find(orders).first();
                    return current != null && "READY".equals(current.getString("phase"))
                            && current.getLong("generation") > original.getLong("generation")
                            && original.getString("homeJob").equals(current.getString("activeJob"))
                            && current.getString("writer") != null && !current.getString("writer").startsWith("handoff:");
                }, () -> String.valueOf(controls.find(orders).first()));
                Await.until("the temporary Job to relinquish its slot", WAIT,
                        () -> replicaJobs(storage).equals(jobs), () -> replicaJobs(storage).toString());
                Await.until("independent table to confirm while retaining its writer", WAIT,
                        () -> controls.find(items).first().getLong("acknowledgedThrough") > independent.getLong("acknowledgedThrough"),
                        () -> String.valueOf(controls.find(items).first()));
                assertThat(controls.find(items).first().getString("writer")).isEqualTo(independent.getString("writer"));
                assertThat(controls.find(orders).first().getString("collection")).isEqualTo(original.getString("collection"));

                var added = control.sourceResponse("PUT", "/api/sources/" + SOURCE + "/srs/replicas/late?capture=" + capture,
                        Map.of("enabled", true), null);
                assertThat(added.statusCode()).as(added.body()).isEqualTo(200);
                var late = new Document("_id.sourceId", SOURCE).append("_id.table", "late");
                Await.until("a new table to keep its own Job without replacing the original", WAIT, () -> {
                    var current = controls.find(late).first();
                    return current != null && "READY".equals(current.getString("phase"))
                            && !original.getString("homeJob").equals(current.getString("homeJob"))
                            && current.getString("homeJob").equals(current.getString("activeJob"))
                            && replicaJobs(storage).containsAll(jobs) && replicaJobs(storage).size() == 2;
                }, () -> String.valueOf(controls.find(late).first()));
                placementsBeforeRestart.put("orders", controls.find(orders).first());
                placementsBeforeRestart.put("items", controls.find(items).first());
                placementsBeforeRestart.put("late", controls.find(late).first());

            }

            try (var server = Tiers.IN_PROCESS.launch(storage);
                    var cache = MongoClients.create(storage.cacheUri())) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                var controls = SystemCollections.SRS_REPLICA_CONTROL.on(cache.getDatabase(storage.cacheDatabase()));
                for (var entry : placementsBeforeRestart.entrySet()) {
                    String table = entry.getKey();
                    var old = entry.getValue();
                    var identity = new Document("_id.sourceId", SOURCE).append("_id.table", table);
                    Await.until("restored placement and writer for " + table, WAIT, () -> {
                        var current = controls.find(identity).first();
                        return current != null && current.getString("writer") != null
                                && !current.getString("writer").equals(old.getString("writer"))
                                && "READY".equals(current.getString("phase"));
                    }, () -> String.valueOf(controls.find(identity).first()));
                    assertThat(controls.find(identity).first()).containsEntry("collection", old.getString("collection"))
                            .containsEntry("homeJob", old.getString("homeJob"))
                            .containsEntry("activeJob", old.getString("activeJob"))
                            .containsEntry("generation", old.getLong("generation"))
                            .containsEntry("acknowledgedThrough", old.getLong("acknowledgedThrough"));
                }
                assertThat(replicaJobs(storage)).hasSize(2);
            }
        }
    }

    private static void assertIdleControlReads(com.mongodb.client.MongoDatabase cache, String bootId, List<Document> ids) {
        // The idle vertices perform transactional point reads. Reconciliation uses a batch filter.
        var filter = new Document("appName", MongoConnection.processTag(bootId))
                .append("command.find", SystemCollections.SRS_REPLICA_CONTROL.collectionName())
                .append("command.autocommit", false).append("command.filter._id", new Document("$in", ids));
        var profile = cache.getCollection("system.profile");
        cache.runCommand(new Document("profile", 1).append("filter", filter));
        try {
            var start = Await.answered("the first idle control read", WAIT,
                    () -> java.util.Optional.ofNullable(profile.find(filter).first())).getDate("ts");
            var window = Duration.ofSeconds(4);
            var end = java.util.Date.from(start.toInstant().plus(window));
            var sample = new Document(filter).append("ts", new Document("$gte", start).append("$lt", end));
            Await.until("two authority checks per ready table and a read past the sample window", WAIT,
                    () -> ids.stream().allMatch(id -> profile.countDocuments(new Document(filter)
                            .append("command.filter._id", id).append("ts", new Document("$gte", start))) >= 2)
                            && profile.countDocuments(new Document(filter).append("ts", new Document("$gte", end))) > 0,
                    () -> "replica control reads: " + profile.countDocuments(sample));
            long reads = profile.countDocuments(sample);
            assertThat((double) reads / window.toSeconds()).as("idle replica control reads per second for two ready tables")
                    .isPositive().isLessThanOrEqualTo(10);
        } finally {
            cache.runCommand(new Document("profile", 0).append("filter", "unset"));
        }
    }

    private static List<Long> replicaJobs(PreparedNativeStore storage) {
        return Hazelcast.getAllHazelcastInstances().stream()
                .filter(member -> storage.clusterId().equals(member.getConfig().getClusterName()))
                .flatMap(member -> member.getJet().getJobs().stream())
                .filter(job -> job.getName() != null && job.getName().startsWith("tapstate.srs.replica.")
                        && JobStatus.RUNNING.equals(job.getStatus()))
                .map(Job::getId).distinct().toList();
    }
}
