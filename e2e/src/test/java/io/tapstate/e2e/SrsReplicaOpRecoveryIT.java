package io.tapstate.e2e;

import static io.tapstate.e2e.SrsLogJobRecoveryIT.A;
import static io.tapstate.e2e.SrsLogJobRecoveryIT.B;
import static io.tapstate.e2e.SrsLogJobRecoveryIT.SOURCE;
import static org.assertj.core.api.Assertions.assertThat;

import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.common.JsonReader;
import io.tapstate.spi.store.SrsReplicaSettingsStore;
import io.tapstate.testsupport.DockerGate;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.junit.jupiter.api.Test;

/** Replica-only write faults and loss of replica data or ownership on an isolated OP instance. */
class SrsReplicaOpRecoveryIT {
    private static final Duration WAIT = Duration.ofSeconds(90);

    @Test
    void aFailedWriterRebuildsLostRowsInTheVerifiedCollectionAfterRestart() {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        try (var fixture = new SrsLogJobRecoveryIT.Fixture()) {
            Original original;
            Map<String, Long> businessAck;
            try (var process = (RealProcessServer) Tiers.REAL_PROCESS.launch(fixture.storage)) {
                var control = fixture.configure(process);
                original = ready(fixture, control);
                var replica = fixture.cache.getCollection(original.collection());
                fixture.cache.runCommand(new Document("collMod", original.collection())
                        .append("validator", new Document("oid", new Document("$ne", 4))));
                fixture.writeMixedBatch(4);
                var failed = Await.answered("only the isolated replica write to fail validation", WAIT, () -> {
                    var status = control.srsDetails(SOURCE, suffix(original.capture()));
                    return "FAILED".equals(status.get("state"))
                            ? java.util.Optional.of(status) : java.util.Optional.empty();
                });
                assertThat(((Number) failed.get("appliedThrough")).longValue()).isEqualTo(original.ack());
                assertThat(storedControl(fixture).get("write")).isNull();
                assertThat(replica.countDocuments(new Document("_id", 4))).isZero();
                assertThat(fixture.marks(original.chain(), A, 4)).hasSize(1);
                fixture.awaitTargets(control, original.chain(), 4, original.businessAck());
                businessAck = fixture.confirmed(original.chain());
                System.out.println("OP replica-only fault " + failed + " durable=" + storedControl(fixture));
            }

            var deletion = fixture.cache.getCollection(original.collection()).deleteMany(new Document());
            assertThat(deletion.getDeletedCount()).isPositive();
            fixture.cache.runCommand(new Document("collMod", original.collection())
                    .append("validator", new Document()));

            try (var process = (RealProcessServer) Tiers.REAL_PROCESS.launch(fixture.storage)) {
                var control = new ControlPlane(process.baseUrl());
                fixture.storage.loginAndAwaitBusiness(control);
                fixture.writeMixedBatch(5);
                fixture.awaitTargets(control, original.chain(), 5, businessAck);
                var before = control.srsDetails(SOURCE, suffix(original.capture()));
                assertThat(before).containsEntry("collection", original.collection());
                var rebuild = control.sourceResponse("POST", "/api/sources/" + SOURCE + "/srs/replicas/" + A + "/rebuild?capture=" + original.capture(),
                        Map.of("expectedGeneration", before.get("generation"), "expectedKeyVersion", before.get("keyVersion"),
                                "configurationRevision", before.get("configurationRevision")), null);
                assertThat(rebuild.statusCode()).as("rebuild %s, replica %s, durable %s",
                        rebuild.body(), before, storedControl(fixture)).isEqualTo(200);
                var replica = fixture.cache.getCollection(original.collection());
                Await.until("the verified collection to recover every source row", WAIT, () -> {
                    var state = control.srsDetails(SOURCE, suffix(original.capture()));
                    return "READY".equals(state.get("state")) && original.collection().equals(state.get("collection"))
                            && ((Number) state.get("generation")).longValue() > original.generation()
                            && replica.countDocuments(new Document("_id", 5)) == 1;
                }, () -> control.srsDetails(SOURCE, suffix(original.capture())).toString());
                assertThat(values(replica)).containsExactlyElementsOf(values(fixture.source.getCollection(A)));
                assertThat(fixture.documents.miningChainIds()).containsExactly(original.chain());
            }
        }
    }


    @Test
    void aQuiescentVerifiedMappingRebuildsLostRowsWithoutMovingOtherAcksBack() {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        try (var fixture = new SrsLogJobRecoveryIT.Fixture()) {
            Original original;
            try (var process = Tiers.REAL_PROCESS.launch(fixture.storage)) {
                original = ready(fixture, fixture.configure(process));
            }
            var drained = storedControl(fixture);
            assertThat(drained.getString("writer")).isNotBlank();
            assertThat(drained.get("write")).isNull();
            var replica = fixture.cache.getCollection(original.collection());
            assertThat(replica.deleteMany(new Document()).getDeletedCount()).isPositive();
            try (var process = Tiers.REAL_PROCESS.launch(fixture.storage)) {
                var control = new ControlPlane(process.baseUrl());
                fixture.storage.loginAndAwaitBusiness(control);
                var before = control.srsDetails(SOURCE, suffix(original.capture()));
                assertThat(before).containsEntry("collection", original.collection()).containsEntry("state", "READY");
                var rebuilt = control.sourceResponse("POST", "/api/sources/" + SOURCE + "/srs/replicas/" + A
                                + "/rebuild?capture=" + original.capture(),
                        Map.of("expectedGeneration", before.get("generation"), "expectedKeyVersion", before.get("keyVersion"),
                                "configurationRevision", before.get("configurationRevision")), null);
                assertThat(rebuilt.statusCode()).as(rebuilt.body()).isEqualTo(200);
                fixture.writeMixedBatch(4);
                fixture.awaitTargets(control, original.chain(), 4, original.businessAck());
                Await.until("the original mapped collection to recover all rows and the new marker", WAIT, () -> {
                    var status = control.srsDetails(SOURCE, suffix(original.capture()));
                    return "READY".equals(status.get("state")) && original.collection().equals(status.get("collection"))
                            && ((Number) status.get("generation")).longValue() > original.generation()
                            && replica.countDocuments(new Document("_id", 4)) == 1;
                }, () -> control.srsDetails(SOURCE, suffix(original.capture())).toString());
                assertThat(values(replica)).containsExactlyElementsOf(values(fixture.source.getCollection(A)));
                assertThat(fixture.documents.miningChainIds()).containsExactly(original.chain());
            }
        }
    }

    @Test
    void aMissingPhysicalCollectionCannotAdvanceItsAckBeforeConfirmedRebuild() {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        try (var fixture = new SrsLogJobRecoveryIT.Fixture()) {
            Original original;
            try (var process = Tiers.REAL_PROCESS.launch(fixture.storage)) {
                original = ready(fixture, fixture.configure(process));
            }
            var replica = fixture.cache.getCollection(original.collection());
            replica.drop();
            try (var process = Tiers.REAL_PROCESS.launch(fixture.storage)) {
                var control = new ControlPlane(process.baseUrl());
                fixture.storage.loginAndAwaitBusiness(control);
                fixture.writeMixedBatch(4);
                fixture.awaitTargets(control, original.chain(), 4, original.businessAck());
                Await.until("the missing replica to stop with its original ACK", WAIT, () -> {
                    var status = control.srsDetails(SOURCE, suffix(original.capture()));
                    return "FAILED".equals(status.get("state")) && storedControl(fixture).get("writer") == null;
                }, () -> control.srsDetails(SOURCE, suffix(original.capture())).toString());
                var before = control.srsDetails(SOURCE, suffix(original.capture()));
                assertThat(before).containsEntry("collection", original.collection());
                assertThat(((Number) before.get("appliedThrough")).longValue()).isEqualTo(original.ack());
                assertThat(fixture.cache.listCollectionNames()).doesNotContain(original.collection());

                var rebuilt = control.sourceResponse("POST", "/api/sources/" + SOURCE + "/srs/replicas/" + A
                                + "/rebuild?capture=" + original.capture(),
                        Map.of("expectedGeneration", before.get("generation"), "expectedKeyVersion", before.get("keyVersion"),
                                "configurationRevision", before.get("configurationRevision")), null);
                assertThat(rebuilt.statusCode()).as(rebuilt.body()).isEqualTo(200);
                fixture.writeMixedBatch(5);
                Await.until("the original collection to rebuild and catch up", WAIT, () -> {
                    var status = control.srsDetails(SOURCE, suffix(original.capture()));
                    return "READY".equals(status.get("state")) && original.collection().equals(status.get("collection"))
                            && ((Number) status.get("generation")).longValue() > original.generation()
                            && replica.countDocuments(new Document("_id", 5)) == 1;
                }, () -> control.srsDetails(SOURCE, suffix(original.capture())).toString());
                assertThat(values(replica)).containsExactlyElementsOf(values(fixture.source.getCollection(A)));
            }
        }
    }

    @Test
    void aMissingMappingRetainsTheOriginalRowsAndNamesTheRecoveryBlocker() {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        try (var fixture = new SrsLogJobRecoveryIT.Fixture()) {
            Original original;
            try (var process = Tiers.REAL_PROCESS.launch(fixture.storage)) {
                original = ready(fixture, fixture.configure(process));
            }
            var replica = fixture.cache.getCollection(original.collection());
            var retained = values(replica);
            assertThat(retained).isNotEmpty();
            var controls = SystemCollections.SRS_REPLICA_CONTROL.on(fixture.cache);
            assertThat(controls.deleteOne(replicaIdentity()).getDeletedCount()).isOne();

            try (var process = Tiers.REAL_PROCESS.launch(fixture.storage)) {
                var control = new ControlPlane(process.baseUrl());
                fixture.storage.loginAndAwaitBusiness(control);
                fixture.writeMixedBatch(4);
                fixture.awaitTargets(control, original.chain(), 4, original.businessAck());

                assertThat(controls.countDocuments(replicaIdentity())).isZero();
                assertThat(values(replica)).containsExactlyElementsOf(retained);
                assertThat(fixture.cache.listCollectionNames().into(new ArrayList<>()).stream()
                        .filter(name -> name.startsWith("sr_"))).containsExactly(original.collection());
                var unavailable = Await.answered("the replica to explain the missing ownership mapping", WAIT, () -> {
                    var state = control.srsDetails(SOURCE, suffix(original.capture()));
                    return state.get("failure") == null ? java.util.Optional.empty() : java.util.Optional.of(state);
                });
                assertThat(unavailable).containsEntry("state", "FAILED");
            var diagnostic = (Map<?, ?>) unavailable.get("failure");
            assertThat(diagnostic.get("code")).isEqualTo(io.tapstate.spi.store.IoError.DOCUMENT_UNREADABLE.code());
            var params = (Map<?, ?>) diagnostic.get("params");
            assertThat(params.get("id")).isEqualTo(SOURCE + "/" + A);
            assertThat(params.get("field")).isEqualTo("collection");
                assertThat(((java.util.List<?>) unavailable.get("actions")).contains("rebuild")).isFalse();
            }
        }
    }


    @Test
    void cacheLossPreservesTheSavedRowKeyAndStoppedDependentGuard() {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        String dependent = "stopped_replica_dependent";
        try (var fixture = new SrsLogJobRecoveryIT.Fixture();
                var configuration = MongoConfigurationDomain.openExisting(
                        new MongoConnectionSettings(fixture.storage.configurationUri(), null, Duration.ofSeconds(5)))) {
            Original original;
            SrsReplicaSettingsStore.Settings saved;
            SrsReplicaSettingsStore.Identity identity;
            try (var process = Tiers.REAL_PROCESS.launch(fixture.storage)) {
                var control = fixture.configure(process);
                original = ready(fixture, control);
                identity = new SrsReplicaSettingsStore.Identity(SOURCE, original.capture(), fixture.source.getName(), "", A);
                saved = configuration.srsReplicaSettings().get(identity).orElseThrow();
                fixture.workspace.put(dependent + ".tap.yml", """
                        version: tapstate/v1
                        kind: pipeline
                        id: %s
                        source: [{ id: %s, srs: true }]
                        settings: { read_mode: snapshot_and_cdc }
                        transforms:
                          - id: replica_totals
                            from: [%s]
                            type: aggregate
                            key: [oid]
                            groupBy: { name: $name }
                            fields:
                              row_count: { count: true }
                        serve:
                          from: replica_totals
                          sync: [{ source: log_recovery_output, write_mode: upsert, on_full_load: clear }]
                        """.formatted(dependent, SOURCE, A));
                control.apply(fixture.workspace);
                assertThat(((Number) control.srsDetails(SOURCE, suffix(original.capture())).get("dependents")).intValue())
                        .isEqualTo(1);
            }

            fixture.cache.drop();
            assertThat(fixture.cache.listCollectionNames().into(new ArrayList<>())).isEmpty();
            assertThat(configuration.srsReplicaSettings().get(identity)).contains(saved);
            try (var process = Tiers.REAL_PROCESS.launch(fixture.storage)) {
                var control = new ControlPlane(process.baseUrl());
                control.login(fixture.storage.username(), fixture.storage.password());
                var plan = recovery(control, "plan", Map.of("scope", "CLUSTER", "pipelineIds", List.of()));
                recovery(control, "confirm", Map.of("operationId", plan.get("operationId"), "planHash", plan.get("planHash"),
                        "controlRevision", plan.get("controlRevision"), "confirmed", true));
                Await.until("the original cluster recovery plan to complete", WAIT,
                        () -> "COMPLETE".equals(recovery(control, "status", Map.of("operationId", plan.get("operationId"))).get("phase")),
                        () -> recovery(control, "status", Map.of("operationId", plan.get("operationId"))).toString());
                fixture.storage.awaitBusiness(control);
                control.discoverSchema(SOURCE, "mongodb", Map.of("uri", fixture.inputUri, "database", fixture.source.getName(), "isUri", true));
                Await.until("the saved Source to prepare the original binding in the recovered CACHE", WAIT,
                        () -> control.sourceResponse("GET", path(original.capture()), Map.of(), null).statusCode() == 200,
                        () -> control.srsDetails(SOURCE, "").toString());
                var refused = control.sourceResponse("PUT", path(original.capture()),
                        Map.of("enabled", true, "expectedKeyVersion", saved.keyVersion(),
                                "rowKey", Map.of("kind", "SELECTED", "fields", List.of("oid"))), null);
                assertThat(refused.body()).contains("TS0480052", dependent);
                assertThat(configuration.srsReplicaSettings().get(identity)).contains(saved);
            }
        }
    }

    @Test
    void restoringAConfigArchiveRetainsEnabledAndDisabledReplicaKeysWithAnEmptyCache() throws Exception {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        try (var fixture = new SrsLogJobRecoveryIT.Fixture()) {
            String restoredName = fixture.storage.configurationDatabase() + "_bkp";
            String restoredUri = SharedMongo.replicaSetUrl(restoredName);
            try (var before = MongoConfigurationDomain.openExisting(
                    new MongoConnectionSettings(fixture.storage.configurationUri(), null, Duration.ofSeconds(5)));
                    var raw = com.mongodb.client.MongoClients.create(restoredUri)) {
                Original original;
                SrsReplicaSettingsStore.Identity enabledIdentity;
                SrsReplicaSettingsStore.Identity disabledIdentity;
                SrsReplicaSettingsStore.Settings enabledSettings;
                SrsReplicaSettingsStore.Settings disabledSettings;
                String dependent = "archived_replica_dependent";
                try (var process = Tiers.REAL_PROCESS.launch(fixture.storage)) {
                    var control = fixture.configure(process);
                    original = ready(fixture, control);
                    enabledIdentity = new SrsReplicaSettingsStore.Identity(SOURCE, original.capture(),
                            fixture.source.getName(), "", A);
                    disabledIdentity = new SrsReplicaSettingsStore.Identity(SOURCE, original.capture(),
                            fixture.source.getName(), "", B);
                    String second = "/replicas/" + B + "?capture=" + original.capture();
                    String secondPath = "/api/sources/" + SOURCE + "/srs" + second;
                    control.sourceRequest("PUT", secondPath, Map.of("enabled", true), null, 200);
                    var secondReady = Await.answered("the second replica to become ready", WAIT, () -> {
                        var status = control.srsDetails(SOURCE, second);
                        return "READY".equals(status.get("state")) ? java.util.Optional.of(status) : java.util.Optional.empty();
                    });
                    control.sourceRequest("PUT", secondPath,
                            Map.of("enabled", false, "expectedKeyVersion", secondReady.get("keyVersion")), null, 200);
                    enabledSettings = before.srsReplicaSettings().get(enabledIdentity).orElseThrow();
                    disabledSettings = before.srsReplicaSettings().get(disabledIdentity).orElseThrow();
                    assertThat(enabledSettings.enabled()).isTrue();
                    assertThat(disabledSettings.enabled()).isFalse();
                    fixture.workspace.put(dependent + ".tap.yml", """
                            version: tapstate/v1
                            kind: pipeline
                            id: %s
                            source: [{ id: %s, srs: true }]
                            settings: { read_mode: snapshot_and_cdc }
                            transforms:
                              - id: archived_totals
                                from: [%s]
                                type: aggregate
                                key: [oid]
                                groupBy: { name: $name }
                                fields:
                                  row_count: { count: true }
                            serve:
                              from: archived_totals
                              sync: [{ source: log_recovery_output, write_mode: upsert, on_full_load: clear }]
                            """.formatted(dependent, SOURCE, A));
                    control.apply(fixture.workspace);
                }

                try {
                    SharedMongo.restoreConfigurationArchive(fixture.storage.configurationDatabase(), restoredName);
                    var restored = raw.getDatabase(restoredName);
                    assertThat(SystemCollections.SRS_REPLICA_SETTINGS.on(restored).countDocuments()).isEqualTo(2);
                    try (var after = MongoConfigurationDomain.openExisting(
                            new MongoConnectionSettings(restoredUri, null, Duration.ofSeconds(5)))) {
                        assertThat(after.srsReplicaSettings().get(enabledIdentity)).contains(enabledSettings);
                        assertThat(after.srsReplicaSettings().get(disabledIdentity)).contains(disabledSettings);
                    }
                    fixture.cache.drop();
                    assertThat(fixture.cache.listCollectionNames().into(new ArrayList<>())).isEmpty();
                    try (var process = RealProcessServer.startPreparedInJvm(restoredUri,
                            List.of("-Xmx768m", "-XX:ActiveProcessorCount=2"), fixture.storage.connectorDirectory(),
                            port -> List.of("--tapstate.cluster.id=" + fixture.storage.clusterId(),
                                    "--tapstate.hz.member-port=0", "--tapstate.hz.jet.cooperative-thread-count=2"))) {
                        var control = new ControlPlane(process.baseUrl());
                        control.login(fixture.storage.username(), fixture.storage.password());
                        var plan = recovery(control, "plan", Map.of("scope", "CLUSTER", "pipelineIds", List.of()));
                        recovery(control, "confirm", Map.of("operationId", plan.get("operationId"), "planHash", plan.get("planHash"),
                                "controlRevision", plan.get("controlRevision"), "confirmed", true));
                        Await.until("restored CONFIG recovery to complete", WAIT,
                                () -> "COMPLETE".equals(recovery(control, "status",
                                        Map.of("operationId", plan.get("operationId"))).get("phase")),
                                () -> recovery(control, "status", Map.of("operationId", plan.get("operationId"))).toString());
                        fixture.storage.awaitBusiness(control);
                        control.discoverSchema(SOURCE, "mongodb", Map.of("uri", fixture.inputUri,
                                "database", fixture.source.getName(), "isUri", true));
                        Await.until("the archived Source to prepare its original binding", WAIT,
                                () -> control.sourceResponse("GET", path(original.capture()), Map.of(), null).statusCode() == 200,
                                () -> control.srsDetails(SOURCE, "").toString());
                        var refused = control.sourceResponse("PUT", path(original.capture()),
                                Map.of("enabled", true, "expectedKeyVersion", enabledSettings.keyVersion(),
                                        "rowKey", Map.of("kind", "SELECTED", "fields", List.of("oid"))), null);
                        assertThat(refused.body()).contains("TS0480052", dependent);
                        String second = "/replicas/" + B + "?capture=" + original.capture();
                        var disabled = control.srsDetails(SOURCE, second);
                        assertThat(disabled).containsEntry("state", "DISABLED").containsEntry("collection", null);
                        assertThat(((Number) disabled.get("keyVersion")).longValue()).isEqualTo(disabledSettings.keyVersion());
                    }
                } finally {
                    raw.getDatabase(restoredName).drop();
                }
            }
        }
    }

    private static Map<?, ?> recovery(ControlPlane control, String action, Map<String, ?> body) {
        return (Map<?, ?>) JsonReader.parse(control.sourceRequest("POST", "/api/storage/recovery/" + action,
                body, null, 200).body());
    }

    private record Original(String chain, String capture, String collection, long generation, long ack,
            Map<String, Long> businessAck) {}

    private static Original ready(SrsLogJobRecoveryIT.Fixture f, ControlPlane control) {
        var chain = f.warm(control);
        String capture = f.documents.chain(chain).getString("captureId");
        var enabled = control.sourceResponse("PUT", path(capture), Map.of("enabled", true), null);
        assertThat(enabled.statusCode()).as(enabled.body()).isEqualTo(200);
        var ready = Await.answered("the original keyed replica to become ready", WAIT, () -> {
            var status = control.srsDetails(SOURCE, suffix(capture));
            return "READY".equals(status.get("state")) ? java.util.Optional.of(status) : java.util.Optional.empty();
        });
        String collection = (String) ready.get("collection");
        var previous = f.confirmed(chain);
        f.writeMixedBatch(3);
        f.awaitTargets(control, chain, 3, previous);
        Await.until("the original replica to confirm a CDC marker", WAIT,
                () -> f.cache.getCollection(collection).countDocuments(new Document("_id", 3)) == 1
                        && storedControl(f).getLong("acknowledgedThrough") >= SrsLogJobRecoveryIT.logSequence(f.marks(chain, A, 3).getFirst()),
                () -> control.srsDetails(SOURCE, suffix(capture)).toString());
        Document original = storedControl(f);
        return new Original(chain, capture, collection, original.getLong("generation"),
                original.getLong("acknowledgedThrough"), f.confirmed(chain));
    }

    private static java.util.List<org.assertj.core.groups.Tuple> values(com.mongodb.client.MongoCollection<Document> rows) {
        return rows.find().sort(new Document("_id", 1)).map(row -> org.assertj.core.groups.Tuple.tuple(
                row.get("_id", Number.class).longValue(), row.get("oid", Number.class).longValue(), row.getString("name")))
                .into(new ArrayList<>());
    }

    private static Document replicaIdentity() { return new Document("_id.sourceId", SOURCE).append("_id.table", A); }
    private static Document storedControl(SrsLogJobRecoveryIT.Fixture fixture) {
        return SystemCollections.SRS_REPLICA_CONTROL.on(fixture.cache).find(replicaIdentity()).first();
    }

    private static String suffix(String capture) { return "/replicas/" + A + "?capture=" + capture; }
    private static String path(String capture) { return "/api/sources/" + SOURCE + "/srs" + suffix(capture); }
}
