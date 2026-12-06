package io.tapstate.e2e;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.IndexOptions;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.testsupport.DockerGate;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.assertThat;

/** A committed target move with a lost acknowledgement must stop before replay can touch a reused key. */
class DefaultKeyMoveRecoveryIT {
    private static final String PIPELINE = "default_key_move_recovery";
    private static final String TABLE = "MOVE_RECOVERY";
    private static final Duration BOUND = Duration.ofMinutes(2);
    private static final String HOLD = "waitAfterCommandFinishesExecution";

    @Test
    void aCrashedMoveCannotReplayOverAnExternalReplacementAtItsOldKey() throws Exception {
        verifyRecovery(false);
    }

    @Test
    void anUnacknowledgedBusinessKeyMoveCannotTargetTheReplacementRow() throws Exception {
        verifyRecovery(true);
    }

    private void verifyRecovery(boolean explicit) throws Exception {
        DockerGate.require();
        String connector = explicit ? "mongodb-atlas" : "mongodb";
        RealConnectorGate.require("mysql", connector);
        String suffix = UUID.randomUUID().toString().replace("-", "");
        var mysql = SharedMySql.settings("move_recovery_" + suffix);
        try (var connection = SharedMySql.connect(mysql); Statement sql = connection.createStatement();
                var target = NetworkedMongo.startWithTestCommands();
                var storage = PreparedNativeStore.create().retainingConnectorDirectory();
                var targetClient = MongoClients.create(target.uriForThisHost("move_recovery_" + suffix));
                var configClient = MongoClients.create(storage.configurationUri());
                var cacheClient = MongoClients.create(storage.cacheUri())) {
            sql.execute(explicit
                    ? "CREATE TABLE MOVE_RECOVERY (ID INT NOT NULL UNIQUE, VAL INT, ROW_ID INT PRIMARY KEY)"
                    : "CREATE TABLE MOVE_RECOVERY (ID INT PRIMARY KEY, VAL INT)");
            sql.executeUpdate(explicit ? "INSERT INTO MOVE_RECOVERY VALUES (1, 20, 101)"
                    : "INSERT INTO MOVE_RECOVERY VALUES (1, 20)");
            String database = "move_recovery_" + suffix;
            String application = "move-recovery-" + suffix;
            String targetUri = target.uriForThisHost(database) + "&appName=" + application;
            var targetDatabase = targetClient.getDatabase(database);
            var rows = targetDatabase.getCollection(TABLE);
            if (explicit) prepareBusinessIndexes(targetDatabase);
            var admin = targetClient.getDatabase("admin");
            var windows = configClient.getDatabase(storage.configurationDatabase())
                    .getCollection("pipeline_key_move_windows");
            String originalBoot;
            Document pending;
            var first = (RealProcessServer) Tiers.REAL_PROCESS.launch(storage);
            try {
                var control = new ControlPlane(first.baseUrl());
                storage.loginAndAwaitBusiness(control);
                control.registerConnector("mysql", ConnectorJars.bytesFor("mysql"));
                control.registerConnector(connector, ConnectorJars.bytesFor(connector));
                var definitions = workspace(mysql, targetUri, PIPELINE, "recovery-mongo", connector, explicit);
                if (explicit) {
                    control.apply(Map.of("source.tap.yml", definitions.get("source.tap.yml"),
                            "target.tap.yml", definitions.get("target.tap.yml")));
                } else {
                    control.apply(definitions);
                }
                control.discoverSchema("recovery-mysql", "mysql", mysql);
                if (explicit) control.apply(definitions);
                control.lifecycle(PIPELINE, LifecycleVerb.START);
                Await.until("the initial row and its load acknowledgement", BOUND,
                        () -> rows.countDocuments(new Document("ID", 1).append("VAL", 20)) == 1
                                && !control.snapshotTables(PIPELINE).isEmpty()
                                && control.snapshotTables(PIPELINE).values().stream().allMatch(table -> table.landed()),
                        () -> control.pipelineStatus(PIPELINE).toString());

                targetDatabase.runCommand(new Document("profile", 2));
                sql.executeUpdate("UPDATE MOVE_RECOVERY SET VAL=21 WHERE ID=1");
                Await.until("the CDC canary to finish its real target command", BOUND,
                        () -> rows.countDocuments(new Document("ID", 1).append("VAL", 21)) == 1
                                && targetWrites(targetDatabase, database, application) > 0,
                        () -> control.pipelineStatus(PIPELINE).toString());
                var originalId = rows.find(new Document("ID", 1)).first().get("_id");
                var hold = admin.runCommand(new Document("configureFailPoint", HOLD).append("mode", "alwaysOn")
                        .append("data", new Document("ns", database + "." + TABLE)
                                .append("commands", List.of("update"))));
                long entered = hold.get("count", Number.class).longValue();
                try {
                    assertThat(sql.executeUpdate("UPDATE MOVE_RECOVERY SET ID=2 WHERE ID=1")).isEqualTo(1);
                    admin.runCommand(new Document("waitForFailPoint", HOLD)
                            .append("timesEntered", entered + 1).append("maxTimeMS", BOUND.toMillis()));
                    Await.until("the move to be committed while its connector command remains held", BOUND,
                            () -> rows.countDocuments(new Document("ID", 2).append("VAL", 21)) == 1
                                    && rows.countDocuments(new Document("ID", 1)) == 0,
                            () -> rows.find().into(new ArrayList<>()).toString());
                    var moved = rows.find(new Document("_id", originalId)).first();
                    assertThat(moved).containsEntry("ID", 2L);
                    if (explicit) assertThat(moved).containsEntry("ROW_ID", 101L);
                    pending = windows.find(new Document("_id", PIPELINE)).first();
                    assertThat(pending).as("the original CONFIG admission must remain unconfirmed").isNotNull();
                    originalBoot = originalBoot(storage, cacheClient.getDatabase(storage.cacheDatabase()));
                    first.kill();
                } finally {
                    admin.runCommand(new Document("configureFailPoint", HOLD).append("mode", "off"));
                }
            } finally {
                first.close();
            }
            assertThat(windows.find(new Document("_id", PIPELINE)).first()).isEqualTo(pending);
            awaitOriginalBootExpired(storage, cacheClient.getDatabase(storage.cacheDatabase()), originalBoot);

            // A separate legitimate writer reuses A while Tapstate is down. Its source row agrees with it.
            assertThat(sql.executeUpdate(explicit ? "INSERT INTO MOVE_RECOVERY VALUES (1, 99, 202)"
                    : "INSERT INTO MOVE_RECOVERY VALUES (1, 99)")).isEqualTo(1);
            var replacement = new Document("ID", 1).append("VAL", 99);
            if (explicit) replacement.append("ROW_ID", 202L);
            rows.insertOne(replacement);
            List<Document> preserved = rows.find().sort(new Document("ID", 1)).into(new ArrayList<>());
            assertThat(preserved).hasSize(2);
            long writesBeforeRestart = targetWrites(targetDatabase, database, application);
            try (var restarted = Tiers.REAL_PROCESS.launch(storage)) {
                var control = new ControlPlane(restarted.baseUrl());
                storage.loginAndAwaitBusiness(control);
                Await.until("the replacement execution to refuse the ambiguous move before writing", BOUND,
                        () -> control.failure(PIPELINE).filter(failure -> failure.code().equals("TS0480043")).isPresent(),
                        () -> control.pipelineStatus(PIPELINE).toString());
                assertThat(targetWrites(targetDatabase, database, application)).isEqualTo(writesBeforeRestart);
                assertThat(rows.find().sort(new Document("ID", 1)).into(new ArrayList<>())).isEqualTo(preserved);
                assertThat(windows.find(new Document("_id", PIPELINE)).first()).isEqualTo(pending);

                if (explicit) verifyBlockedReset(storage, control, "FAILED");
                control.stop(PIPELINE, false);
                Await.until("the original pipeline to stop with its recovery evidence retained", BOUND,
                        () -> "STOPPED".equals(control.pipelineStatus(PIPELINE).get("displayState")),
                        () -> control.pipelineStatus(PIPELINE).toString());
                assertThat(windows.find(new Document("_id", PIPELINE)).first()).isEqualTo(pending);

                if (explicit) {
                    verifyBlockedReset(storage, control, "STOPPED");
                    assertThat(windows.find(new Document("_id", PIPELINE)).first()).isEqualTo(pending);
                }

                String rebuiltId = PIPELINE + "_rebuilt";
                String rebuiltDatabase = database + "_rebuilt";
                String rebuiltApplication = application + "-rebuilt";
                String rebuiltUri = target.uriForThisHost(rebuiltDatabase) + "&appName=" + rebuiltApplication;
                if (explicit) prepareBusinessIndexes(targetClient.getDatabase(rebuiltDatabase));
                var rebuilt = targetClient.getDatabase(rebuiltDatabase).getCollection(TABLE);
                control.apply(workspace(mysql, rebuiltUri, rebuiltId, "recovery-rebuilt-mongo", connector, explicit));
                control.lifecycle(rebuiltId, LifecycleVerb.START);
                Await.until("a fresh snapshot contains both current source rows", BOUND,
                        () -> rebuilt.countDocuments() == 2
                                && rebuilt.countDocuments(new Document("ID", 1).append("VAL", 99)) == 1
                                && rebuilt.countDocuments(new Document("ID", 2).append("VAL", 21)) == 1
                                && control.snapshotTables(rebuiltId).values().stream().anyMatch(table -> table.landed()),
                        () -> control.pipelineStatus(rebuiltId).toString());
                assertThat(sql.executeUpdate("UPDATE MOVE_RECOVERY SET VAL=73 WHERE ID=1")).isEqualTo(1);
                Await.until("the independent copy catches up through the next update at the reused key", BOUND,
                        () -> rebuilt.countDocuments(new Document("ID", 1).append("VAL", 73)) == 1,
                        () -> control.pipelineStatus(rebuiltId).toString());
                assertThat(rebuilt.countDocuments()).isEqualTo(2);
                assertThat(rebuilt.countDocuments(new Document("ID", 2).append("VAL", 21))).isOne();
                assertThat(rows.find().sort(new Document("ID", 1)).into(new ArrayList<>())).isEqualTo(preserved);
                assertThat(targetWrites(targetDatabase, database, application)).isEqualTo(writesBeforeRestart);
                assertThat(targetWrites(targetDatabase, database, rebuiltApplication)).isZero();
                assertThat(windows.find(new Document("_id", PIPELINE)).first()).isEqualTo(pending);
            }
        }
    }

    private static void verifyBlockedReset(PreparedNativeStore storage, ControlPlane control, String state) {
        var retained = NativePipelineScopes.intent(storage, PIPELINE);
        assertThat(retained.desired().purgeState()).isFalse();
        var original = retained.scope();
        try (var documents = new NativeSrsDocuments(storage)) {
            var channel = documents.directChannel(PIPELINE, "recovery-mysql", original.stateGeneration());
            assertThat(channel).isNotNull();
            var key = channel.get("_id", Document.class);
            var batches = documents.directBatches(key);
            assertThat(batches).isNotEmpty();
            if ("STOPPED".equals(state)) {
                var point = control.resumePoint(PIPELINE);
                assertThat(point).containsKeys("chainId", "token");
                var move = Map.of("chainId", point.get("chainId"), "resumeFrom", Map.of("token", "different-position"));
                var edit = control.sourceRequest("PUT", "/api/pipelines/" + PIPELINE + "/position",
                        Map.of("pipelineId", PIPELINE, "chains", List.of(move)), null, 409);
                assertThat(((Map<?, ?>) JsonReader.parse(edit.body())).get("code")).isEqualTo("TS0480043");
                assertThat(control.resumePoint(PIPELINE)).isEqualTo(point);
                assertThat(documents.directChannel(PIPELINE, "recovery-mysql", original.stateGeneration())).isEqualTo(channel);
                assertThat(documents.directBatches(key)).isEqualTo(batches);
            }
            var response = control.sourceRequest("POST", "/api/pipelines/" + PIPELINE + ":stop",
                    Map.of("purgeState", true), null, 409);
            assertThat(((Map<?, ?>) JsonReader.parse(response.body())).get("code")).isEqualTo("TS0480043");
            assertThat(NativePipelineScopes.intent(storage, PIPELINE)).isEqualTo(retained);
            assertThat(documents.directChannel(PIPELINE, "recovery-mysql", original.stateGeneration())).isEqualTo(channel);
            assertThat(documents.directBatches(key)).isEqualTo(batches);
            assertThat(control.pipelineStatus(PIPELINE)).containsEntry("displayState", state);
        }
    }

    private static void prepareBusinessIndexes(MongoDatabase database) {
        var rows = database.getCollection(TABLE);
        rows.createIndex(new Document("ROW_ID", 1), new IndexOptions().unique(true));
        rows.createIndex(new Document("ID", 1), new IndexOptions().unique(true));
    }

    private static long targetWrites(MongoDatabase database, String name, String application) {
        var writes = new ArrayList<Document>();
        writes.add(new Document("ns", name + "." + TABLE)
                .append("op", new Document("$in", List.of("insert", "update", "remove"))));
        for (String command : List.of("insert", "update", "delete", "findAndModify", "drop", "create", "createIndexes", "collMod")) {
            writes.add(new Document("command." + command, TABLE));
        }
        return database.getCollection("system.profile").countDocuments(new Document("appName", application)
                .append("$or", writes));
    }

    private static String originalBoot(PreparedNativeStore storage, MongoDatabase database) {
        var sessions = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database)
                .find(new Document("_id.clusterId", storage.clusterId())
                        .append("_id.resourceType", WorkloadClaimType.NODE_SESSION.name()))
                .into(new ArrayList<>());
        assertThat(sessions).hasSize(1);
        return sessions.getFirst().getString("ownerBootId");
    }

    private static void awaitOriginalBootExpired(PreparedNativeStore storage, MongoDatabase database, String boot) {
        var claims = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database);
        Await.until("the crashed process's claims to expire", BOUND,
                () -> claims.aggregate(List.of(
                        new Document("$match", new Document("_id.clusterId", storage.clusterId()).append("ownerBootId", boot)),
                        new Document("$project", new Document("leased", new Document("$gt", List.of("$leaseUntil", "$$NOW"))))))
                        .into(new ArrayList<>()).stream().noneMatch(claim -> Boolean.TRUE.equals(claim.getBoolean("leased"))),
                () -> "original boot=" + boot);
    }

    private static Map<String, String> workspace(Map<String, Object> mysql, String target, String pipelineId, String targetId,
            String connector, boolean explicit) {
        return Map.of("source.tap.yml", """
                version: tapstate/v1
                kind: source
                id: recovery-mysql
                connector: mysql
                config: %s
                mode: cdc
                tables: [MOVE_RECOVERY]
                """.formatted(JsonWriter.write(mysql)), "target.tap.yml", """
                version: tapstate/v1
                kind: source
                id: %s
                connector: %s
                config: { %suri: "%s" }
                """.formatted(targetId, connector, explicit ? "isUri: true, " : "", target), "pipeline.tap.yml", """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source:
                  - { id: recovery-mysql, srs: false }
                serve:
                  from: MOVE_RECOVERY
                  sync:
                    - { source: %s, write_mode: upsert%s }
                """.formatted(pipelineId, targetId, explicit ? ", match_fields: [ID]" : ""));
    }
}
