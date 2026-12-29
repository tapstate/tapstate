package io.tapstate.e2e;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import static org.assertj.core.api.Assertions.assertThat;

/** A restart may pass a committed move only when the original writer and source both confirmed it. */
class DefaultKeyMoveRecoveryIT {
    private static final String PIPELINE = "default_key_move_recovery";
    private static final String TABLE = "MOVE_RECOVERY";
    private static final Duration BOUND = Duration.ofMinutes(2);
    private static final String HOLD = "waitAfterCommandFinishesExecution";

    private enum Crash {
        INFERRED_UNACKED, EXPLICIT_UNACKED, DIRECT_CONFIRMED, SHARED_CONFIRMED,
        NEST_UNACKED, NEST_HANDOVER_UNACKED, NEST_CONFIRMED, SHARED_NEST_UNACKED, SHARED_NEST_CONFIRMED;

        boolean nested() {
            return this == NEST_UNACKED || this == NEST_HANDOVER_UNACKED || this == NEST_CONFIRMED
                    || this == SHARED_NEST_UNACKED || this == SHARED_NEST_CONFIRMED;
        }

        boolean shared() {
            return this == SHARED_CONFIRMED || this == SHARED_NEST_UNACKED || this == SHARED_NEST_CONFIRMED
                    || this == NEST_HANDOVER_UNACKED;
        }

        boolean confirmed() {
            return this == DIRECT_CONFIRMED || this == SHARED_CONFIRMED
                    || this == NEST_CONFIRMED || this == SHARED_NEST_CONFIRMED;
        }
    }

    @Test
    void aDistinctBusinessKeyWaitsForStateAndRefusesAnUnconfirmedMove() throws Exception {
        businessKeyRecovery(false, null);
    }

    @Test
    void aConfirmedSourceKeyMoveRetiresBeforeTheNextBusinessKeyDelete() throws Exception {
        businessKeyRecovery(true, null);
    }

    private enum DeleteGap { BEFORE_WRITE, AFTER_WRITE, REUSED_KEY }

    @ParameterizedTest(name = "{0}")
    @EnumSource(DeleteGap.class)
    void onlyTheUnconfirmedDeleteOfTheOriginalOwnerCanBeReplayed(DeleteGap gap) throws Exception {
        businessKeyRecovery(true, gap);
    }

    private static void businessKeyRecovery(boolean confirmed, DeleteGap gap) throws Exception {
        DockerGate.require();
        RealConnectorGate.require("mysql", "mongodb", "mongodb-atlas");
        String database = "nest_business_" + UUID.randomUUID().toString().replace("-", "");
        var mysql = SharedMySql.settings(database);
        try (var db = new org.testcontainers.containers.MongoDBContainer(SharedMongo.IMAGE)
                .withTmpFs(Map.of("/data/db", "rw,size=1g", "/data/configdb", "rw,size=16m"))
                .withCommand("--replSet", "docker-rs", "--bind_ip_all", "--setParameter", "enableTestCommands=1")) {
            db.start();
            verifyBusinessKeyDelivery(db, database, mysql, confirmed, gap);
        }
    }

    private static void verifyBusinessKeyDelivery(org.testcontainers.containers.MongoDBContainer db,
            String database, Map<String, Object> mysql, boolean confirmed, DeleteGap gap) throws Exception {
        try (var connection = SharedMySql.connect(mysql); var sql = connection.createStatement();
                var storage = PreparedNativeStore.createOn(db).retainingConnectorDirectory();
                var client = MongoClients.create(storage.cacheUri());
                var documents = new NativeSrsDocuments(storage);
                var server = (RealProcessServer) Tiers.REAL_PROCESS.launch(storage)) {
            sql.execute("CREATE TABLE MOVE_RECOVERY (ID INT NOT NULL UNIQUE, VAL INT, ROW_ID INT PRIMARY KEY)");
            sql.execute("CREATE TABLE MOVE_ITEMS (ITEM_ID INT PRIMARY KEY, PARENT_ID INT NOT NULL)");
            sql.executeUpdate("INSERT INTO MOVE_RECOVERY VALUES (101, 20, 41), (102, 30, 42)");
            sql.executeUpdate("INSERT INTO MOVE_ITEMS VALUES (7, 41), (8, 42)");
            var target = client.getDatabase(database);
            prepareBusinessIndexes(target);
            var rows = target.getCollection(TABLE);
            var cache = client.getDatabase(storage.cacheDatabase());
            var states = SystemCollections.CACHE_NEST_STATE.on(cache);
            var roots = new Document("state.kind", "root");
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector("mysql", ConnectorJars.bytesFor("mysql"));
            control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
            control.registerConnector("mongodb-atlas", ConnectorJars.bytesFor("mongodb-atlas"));
            String application = "business-" + database;
            var uri = db.getReplicaSetUrl(database);
            var targetUri = uri + (uri.contains("?") ? "&" : "?") + "appName=" + application;
            var definitions = new java.util.LinkedHashMap<>(workspace(mysql, targetUri,
                    PIPELINE, "recovery-mongo", "mongodb-atlas", Crash.SHARED_NEST_CONFIRMED));
            definitions.compute("pipeline.tap.yml", (name, yaml) -> yaml.replace("type: nest",
                    "type: nest\n    execution: { parallelism: 1 }").replace("key: [ROW_ID]",
                    "key: [ROW_ID]\n      trackKeyChanges: true"));
            control.apply(Map.of("source.tap.yml", definitions.get("source.tap.yml"), "target.tap.yml", definitions.get("target.tap.yml")));
            control.discoverSchema("recovery-mysql", "mysql", mysql);
            control.apply(definitions);
            var admin = client.getDatabase("admin");
            target.runCommand(new Document("profile", 2));
            var hold = admin.runCommand(new Document("configureFailPoint", "failCommand")
                    .append("mode", new Document("times", 1))
                    .append("data", new Document("failCommands", List.of("update"))
                            .append("namespace", states.getNamespace().getFullName())
                            .append("blockConnection", true).append("blockTimeMS", 12000)));
            try (var targetChanges = rows.watch().maxAwaitTime(250, java.util.concurrent.TimeUnit.MILLISECONDS).cursor()) {
                control.lifecycle(PIPELINE, LifecycleVerb.START);
                admin.runCommand(new Document("waitForFailPoint", "failCommand")
                        .append("timesEntered", hold.get("count", Number.class).longValue() + 1).append("maxTimeMS", 60000));
                assertThat(states.countDocuments(roots)).isZero();
                long observeUntil = System.nanoTime() + Duration.ofSeconds(2).toNanos();
                while (System.nanoTime() < observeUntil) {
                    assertThat(targetChanges.tryNext()).as("no target dispatch during the suspended root write").isNull();
                }
                assertThat(SystemCollections.CACHE_NEST_FULL_LOAD_REPLAY.on(cache)
                        .countDocuments(new Document("_id.ordinal", new Document("$gt", 0)))).isZero();
                var membership = documents.pipelineMembership(PIPELINE, "recovery-mysql").get("_id", Document.class);
                var offset = documents.consumerOffset(membership.getString("chain"), membership.getString("consumer"));
                assertThat(offset.get("progress", Document.class).getList("snapshotCompletedTables", String.class))
                        .filteredOn(TABLE::equals).isEmpty();
                assertThat(states.countDocuments(roots)).isZero();
                assertThat(rows.countDocuments()).isZero();
                assertThat(target.getCollection("system.profile").countDocuments(new Document("ns", database + "." + TABLE)
                        .append("op", new Document("$in", List.of("insert", "update", "remove"))))).isZero();
            } finally {
                admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
            }
            Await.until("both distinct-key documents and their full-load confirmations", BOUND,
                    () -> rows.countDocuments() == 2 && control.snapshotTables(PIPELINE).size() == 2
                            && control.snapshotTables(PIPELINE).values().stream().allMatch(table -> table.landed()),
                    () -> control.pipelineStatus(PIPELINE) + " " + rows.find().into(new ArrayList<>()));
            var durable = states.find(roots).into(new ArrayList<>());
            assertThat(durable).hasSize(2).allSatisfy(root -> {
                var payload = root.get("state", Document.class).get("payload", Document.class);
                var outputs = payload.get("history", Document.class).getList("outputs", List.class);
                assertThat(outputs).singleElement().satisfies(pair -> {
                    assertThat((Document) pair.get(0)).containsEntry("key", List.of("ID"));
                    assertThat((Document) pair.get(1)).containsEntry("visible", true);
                });
            });
            var original = rows.find(new Document("ID", 101)).first();
            var untouched = rows.find(new Document("ID", 102)).first();
            assertThat(original).containsOnlyKeys("_id", "ID", "ROW_ID", "VAL", "items")
                    .containsEntry("ROW_ID", 41L).containsEntry("VAL", 20L);
            assertThat(original.getList("items", Document.class)).containsExactly(new Document("ITEM_ID", 7L).append("PARENT_ID", 41L));
            assertThat(untouched).containsOnlyKeys("_id", "ID", "ROW_ID", "VAL", "items")
                    .containsEntry("ROW_ID", 42L).containsEntry("VAL", 30L);
            assertThat(untouched.getList("items", Document.class)).containsExactly(new Document("ITEM_ID", 8L).append("PARENT_ID", 42L));
            var membership = documents.pipelineMembership(PIPELINE, "recovery-mysql").get("_id", Document.class);
            var chain = membership.getString("chain");
            var consumer = membership.getString("consumer");
            var windows = client.getDatabase(storage.configurationDatabase()).getCollection("pipeline_key_move_windows");
            var interval = new Document("_id", PIPELINE);
            // Item 7 still names 41. The root update alone cannot cascade its foreign key.
            var expected = new Document(original).append("ROW_ID", 51L).append("VAL", 21L)
                    .append("items", List.of());
            var profile = target.getCollection("system.profile");
            var targetOperations = new Document("ns", database + "." + TABLE)
                    .append("op", new Document("$in", List.of("insert", "update", "remove")));
            var initialWrites = profile.find(targetOperations).into(new ArrayList<>());
            assertThat(initialWrites).extracting(write -> write.get("command", Document.class).get("q"))
                    .containsExactlyInAnyOrder(new Document("ID", 101L), new Document("ID", 102L));
            if (gap != null) {
                assertThat(sql.executeUpdate("UPDATE MOVE_RECOVERY SET ROW_ID=51, VAL=21 WHERE ROW_ID=41")).isOne();
                Await.until("the source move to settle before the independent deletion", BOUND,
                        () -> acknowledged(documents, chain, consumer) >= 0 && windows.countDocuments(interval) == 0
                                && expected.equals(rows.find(new Document("ID", 101)).first()),
                        () -> control.pipelineStatus(PIPELINE) + " " + rows.find().into(new ArrayList<>()));
                verifyInterruptedDeletion(gap, storage, server, sql, documents, cache, target, admin,
                        chain, consumer, expected, untouched);
                return;
            }
            long safe = acknowledged(documents, chain, consumer);
            String fault = confirmed ? "failCommand" : HOLD;
            var rule = confirmed
                    ? new Document("failCommands", List.of("delete")).append("namespace", windows.getNamespace().getFullName())
                            .append("blockConnection", true).append("blockTimeMS", 10000).append("errorCode", 13)
                    : new Document("ns", database + "." + TABLE).append("commands", List.of("update"));
            var response = admin.runCommand(new Document("configureFailPoint", fault).append("mode", "alwaysOn").append("data", rule));
            String boot;
            long event;
            Document pending;
            try {
                assertThat(sql.executeUpdate("UPDATE MOVE_RECOVERY SET ROW_ID=51, VAL=21 WHERE ROW_ID=41")).isOne();
                admin.runCommand(new Document("waitForFailPoint", fault)
                        .append("timesEntered", response.get("count", Number.class).longValue() + 1).append("maxTimeMS", BOUND.toMillis()));
                event = documents.largestSequence(chain, TABLE);
                assertThat(event).isGreaterThan(safe);
                assertThat(acknowledged(documents, chain, consumer)).isEqualTo(confirmed ? event : safe);
                assertThat(rows.find().into(new ArrayList<>())).containsExactlyInAnyOrder(expected, untouched);
                pending = windows.find(interval).first();
                assertThat(pending).isNotNull();
                boot = originalBoot(storage, cache);
                server.kill();
            } finally {
                admin.runCommand(new Document("configureFailPoint", fault).append("mode", "off"));
            }
            awaitOriginalBootExpired(storage, cache, boot);
            assertThat(windows.find(interval).first()).isEqualTo(pending);
            long beforeRestart = profile.countDocuments(targetOperations);
            try (var replacement = Tiers.REAL_PROCESS.launch(storage)) {
                var restarted = new ControlPlane(replacement.baseUrl());
                storage.loginAndAwaitBusiness(restarted);
                if (!confirmed) {
                    Await.until("the new writer to reject the unresolved handover", BOUND,
                            () -> restarted.failure(PIPELINE).filter(failure -> failure.code().equals(
                                    io.tapstate.spi.store.IoError.KEY_MOVE_RECOVERY_UNCERTAIN.code())).isPresent(),
                            () -> restarted.pipelineStatus(PIPELINE).toString());
                    assertThat(acknowledged(documents, chain, consumer)).isEqualTo(safe);
                    assertThat(windows.find(interval).first()).isEqualTo(pending);
                    assertThat(profile.countDocuments(targetOperations)).isEqualTo(beforeRestart);
                    assertThat(rows.find().into(new ArrayList<>())).containsExactlyInAnyOrder(expected, untouched);
                    return;
                }
                Await.until("retirement of the confirmed handover in the new process", BOUND,
                        () -> windows.countDocuments(interval) == 0 && restarted.state(PIPELINE).orElse(null)
                                == io.tapstate.core.lifecycle.PipelineState.RUNNING,
                        () -> restarted.pipelineStatus(PIPELINE).toString());
                assertThat(rows.find().into(new ArrayList<>())).containsExactlyInAnyOrder(expected, untouched);
                assertThat(sql.executeUpdate("DELETE FROM MOVE_RECOVERY WHERE ROW_ID=51")).isOne();
                Await.until("the moved root to be deleted and durably confirmed", BOUND,
                        () -> rows.countDocuments() == 1 && acknowledged(documents, chain, consumer) > event,
                        () -> restarted.pipelineStatus(PIPELINE) + " " + rows.find().into(new ArrayList<>()));
                assertThat(rows.find().first()).isEqualTo(untouched);
                var removes = new Document("ns", database + "." + TABLE).append("op", "remove")
                        .append("appName", application);
                assertThat(profile.find(removes).into(new ArrayList<>())).singleElement().satisfies(remove -> {
                    var query = remove.get("command", Document.class).get("q", Document.class);
                    var owner = new Document("$and", List.of(
                            new Document("$eq", List.of("$ID", new Document("$literal", 101L))),
                            new Document("$eq", List.of("$ROW_ID", new Document("$literal", 51L)))));
                    assertThat(query).isEqualTo(new Document("$and", List.of(
                            new Document("_id", original.getObjectId("_id")), new Document("$expr", owner))));
                });
                restarted.stop(PIPELINE, false);
                Await.until("the recovered pipeline to stop", BOUND,
                        () -> restarted.state(PIPELINE).orElse(null) == io.tapstate.core.lifecycle.PipelineState.STOPPED,
                        () -> restarted.pipelineStatus(PIPELINE).toString());
            }
        }
    }

    private static void verifyInterruptedDeletion(DeleteGap gap, PreparedNativeStore storage, RealProcessServer server,
            Statement sql, NativeSrsDocuments documents, MongoDatabase cache, MongoDatabase target, MongoDatabase admin,
            String chain, String consumer, Document expected, Document untouched) throws Exception {
        var rows = target.getCollection(TABLE);
        var states = SystemCollections.CACHE_NEST_STATE.on(cache);
        var profile = target.getCollection("system.profile");
        var removes = new Document("ns", rows.getNamespace().getFullName()).append("op", "remove");
        long safe = acknowledged(documents, chain, consumer);
        boolean beforeWrite = gap == DeleteGap.BEFORE_WRITE;
        String fault = beforeWrite ? "failCommand" : HOLD;
        var rule = beforeWrite
                ? new Document("failCommands", List.of("delete")).append("namespace", rows.getNamespace().getFullName())
                        .append("blockConnection", true).append("blockTimeMS", 15000).append("errorCode", 13)
                : new Document("ns", rows.getNamespace().getFullName()).append("commands", List.of("delete"));
        var armed = admin.runCommand(new Document("configureFailPoint", fault).append("mode", "alwaysOn").append("data", rule));
        String boot;
        long event;
        var tombstone = new Document("state.kind", "root").append("state.payload.rootPresent", false);
        try {
            assertThat(sql.executeUpdate("DELETE FROM MOVE_RECOVERY WHERE ROW_ID=51")).isOne();
            admin.runCommand(new Document("waitForFailPoint", fault)
                    .append("timesEntered", armed.get("count", Number.class).longValue() + 1).append("maxTimeMS", BOUND.toMillis()));
            event = documents.largestSequence(chain, TABLE);
            assertThat(event).isGreaterThan(safe);
            assertThat(acknowledged(documents, chain, consumer)).isEqualTo(safe);
            assertThat(rows.find(new Document("ID", 101)).first()).isEqualTo(beforeWrite ? expected : null);
            assertThat(rows.find(new Document("ID", 102)).first()).isEqualTo(untouched);
            assertThat(states.countDocuments(new Document(tombstone).append("state.payload.pendingDelete.version", 1))).isOne();
            boot = originalBoot(storage, cache);
            server.kill();
        } finally {
            admin.runCommand(new Document("configureFailPoint", fault).append("mode", "off"));
        }
        awaitOriginalBootExpired(storage, cache, boot);
        assertThat(acknowledged(documents, chain, consumer)).isEqualTo(safe);
        if (gap == DeleteGap.REUSED_KEY) {
            rows.insertOne(new Document("ID", 101L).append("ROW_ID", 52L).append("VAL", 99L));
        }
        var retained = rows.find().into(new ArrayList<>());
        long originalRemoves = profile.countDocuments(removes);
        try (var replacement = Tiers.REAL_PROCESS.launch(storage)) {
            var control = new ControlPlane(replacement.baseUrl());
            storage.loginAndAwaitBusiness(control);
            Await.until("the exact pending delete to be confirmed or refused", BOUND,
                    () -> acknowledged(documents, chain, consumer) >= event || control.failure(PIPELINE).isPresent(),
                    () -> control.pipelineStatus(PIPELINE) + " " + rows.find().into(new ArrayList<>()));
            if (gap == DeleteGap.REUSED_KEY) {
                assertThat(control.failure(PIPELINE).orElseThrow().code()).isEqualTo("TS0060003");
                assertThat(acknowledged(documents, chain, consumer)).isEqualTo(safe);
                assertThat(rows.find().into(new ArrayList<>())).containsExactlyInAnyOrderElementsOf(retained);
                assertThat(profile.countDocuments(removes)).isEqualTo(originalRemoves);
                return;
            }
            assertThat(control.failure(PIPELINE)).isEmpty();
            assertThat(acknowledged(documents, chain, consumer)).isBetween(event, documents.largestSequence(chain, TABLE));
            assertThat(rows.find().into(new ArrayList<>())).containsExactly(untouched);
            assertThat(profile.countDocuments(removes)).isGreaterThan(originalRemoves);
            var query = profile.find(removes).sort(new Document("$natural", -1)).first()
                    .get("command", Document.class).get("q", Document.class);
            assertThat(query).containsEntry("ID", 101L).containsEntry("ROW_ID", 51L);
        }
    }

    private static long acknowledged(NativeSrsDocuments documents, String chain, String consumer) {
        return documents.consumerOffset(chain, consumer).getList("ringDoneThrough", Document.class).stream()
                .filter(entry -> TABLE.equals(entry.getString("table"))).findFirst().orElseThrow().getLong("sequence");
    }

    @Test
    void aCrashedMoveCannotReplayOverAnExternalReplacementAtItsOldKey() throws Exception {
        verifyRecovery(Crash.INFERRED_UNACKED);
    }

    @Test
    void anUnacknowledgedBusinessKeyMoveCannotTargetTheReplacementRow() throws Exception {
        verifyRecovery(Crash.EXPLICIT_UNACKED);
    }

    @Test
    void aNestedMoveWithALostAcknowledgementLeavesTheOldKeyAlone() throws Exception {
        verifyRecovery(Crash.NEST_UNACKED);
    }

    @Test
    void aLostAcknowledgementDuringRootHandoverCannotReplayIntoTheReusedRootAndBusinessKey() throws Exception {
        verifyRecovery(Crash.NEST_HANDOVER_UNACKED);
    }

    @ParameterizedTest
    @EnumSource(value = Crash.class, names = {"SHARED_NEST_CONFIRMED", "SHARED_NEST_UNACKED"})
    void sharedNestRecoveryRequiresBothSourceAndTargetConfirmation(Crash crash) throws Exception {
        verifyRecovery(crash);
    }

    @Test
    void aConfirmedNestedMoveResumesAndDeletesOnlyTheOriginalDocument() throws Exception {
        verifyRecovery(Crash.NEST_CONFIRMED);
    }

    @ParameterizedTest
    @EnumSource(value = Crash.class, names = {"DIRECT_CONFIRMED", "SHARED_CONFIRMED"})
    void aConfirmedMoveResumesAfterACrashDuringWindowRetirement(Crash crash) throws Exception {
        verifyRecovery(crash);
    }

    @Test
    void aConfirmedSharedMoveStillNeedsTheOriginalLogPosition() throws Exception {
        verifyRecovery(Crash.SHARED_NEST_CONFIRMED, true);
    }

    private enum RootDeleteWindow { BEFORE_TARGET, AFTER_TARGET_WITH_REPLACEMENT, UNINTERRUPTED }

    @ParameterizedTest
    @EnumSource(RootDeleteWindow.class)
    void aRootDeleteAfterMoveRetirementUsesItsOriginalTargetDocument(RootDeleteWindow window) throws Exception {
        DockerGate.require();
        RealConnectorGate.require("mysql", "mongodb-atlas", "mongodb");
        String database = "root_delete_" + UUID.randomUUID().toString().replace("-", "");
        String application = "root-delete-" + database;
        var mysql = SharedMySql.settings(database);
        try (var connection = SharedMySql.connect(mysql); var sql = connection.createStatement();
                var faultServer = NetworkedMongo.startForHostWithTestCommands();
                var storage = PreparedNativeStore.createOn(faultServer).retainingConnectorDirectory()) {
            String uri = faultServer.uriForThisHost(database) + "&appName=" + application;
            try (var targetClient = MongoClients.create(uri);
                    var configClient = MongoClients.create(storage.configurationUri());
                    var cacheClient = MongoClients.create(storage.cacheUri())) {
                var target = targetClient.getDatabase(database);
                var cache = cacheClient.getDatabase(storage.cacheDatabase());
                var rows = target.getCollection(TABLE);
                var admin = targetClient.getDatabase("admin");
                var windows = configClient.getDatabase(storage.configurationDatabase())
                        .getCollection("pipeline_key_move_windows");
                prepareBusinessIndexes(target);
                target.runCommand(new Document("profile", 2));
                sql.execute("CREATE TABLE MOVE_RECOVERY (ID INT NOT NULL UNIQUE, VAL INT, ROW_ID INT PRIMARY KEY)");
                sql.execute("INSERT INTO MOVE_RECOVERY VALUES (101,20,41),(102,30,42)");
                sql.execute("CREATE TABLE MOVE_ITEMS (ITEM_ID INT PRIMARY KEY, PARENT_ID INT NOT NULL)");
                sql.execute("INSERT INTO MOVE_ITEMS VALUES (7,41),(8,42)");
                Document consumer;
                Document peer;
                Document original;
                String boot;
                try (var first = (RealProcessServer) Tiers.REAL_PROCESS.launch(storage)) {
                    var control = new ControlPlane(first.baseUrl());
                    storage.loginAndAwaitBusiness(control);
                    control.registerConnector("mysql", ConnectorJars.bytesFor("mysql"));
                    control.registerConnector("mongodb-atlas", ConnectorJars.bytesFor("mongodb-atlas"));
                    control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                    var definitions = new java.util.LinkedHashMap<>(workspace(mysql, uri, PIPELINE, "recovery-mongo",
                            "mongodb-atlas", Crash.SHARED_NEST_CONFIRMED));
                    definitions.compute("pipeline.tap.yml", (name, pipeline) ->
                            pipeline.replace("key: [ROW_ID]\n", "key: [ROW_ID]\n      trackKeyChanges: true\n"));
                    control.apply(Map.of("source.tap.yml", definitions.get("source.tap.yml"),
                            "target.tap.yml", definitions.get("target.tap.yml")));
                    control.discoverSchema("recovery-mysql", "mysql", mysql);
                    control.apply(definitions);
                    control.lifecycle(PIPELINE, LifecycleVerb.START);
                    Await.until("both complete Nest documents", BOUND,
                            () -> rows.countDocuments(new Document("items.0", new Document("$exists", true))) == 2
                                    && !control.snapshotTables(PIPELINE).isEmpty()
                                    && control.snapshotTables(PIPELINE).values().stream().allMatch(table -> table.landed()),
                            () -> control.pipelineStatus(PIPELINE).toString());
                    var initialId = rows.find(new Document("ID", 101)).first().getObjectId("_id");
                    assertThat(sql.executeUpdate("UPDATE MOVE_RECOVERY SET ROW_ID=51, VAL=21 WHERE ROW_ID=41")).isOne();
                    try (var log = new NativeSrsDocuments(storage)) {
                        consumer = log.pipelineMembership(PIPELINE, "recovery-mysql").get("_id", Document.class);
                        Await.until("the move to land at its original identity and retire", BOUND, () ->
                                rows.countDocuments(new Document("_id", initialId).append("ROW_ID", 51).append("VAL", 21)) == 1
                                        && rootProgress(log, consumer) == 0
                                        && windows.countDocuments(new Document("_id", PIPELINE)) == 0,
                                () -> control.pipelineStatus(PIPELINE) + ", root position " + rootProgress(log, consumer));
                    }
                    original = rows.find(new Document("ID", 101)).first();
                    peer = rows.find(new Document("ID", 102)).first();
                    if (window == RootDeleteWindow.UNINTERRUPTED) {
                        assertThat(sql.executeUpdate("DELETE FROM MOVE_RECOVERY WHERE ROW_ID=51")).isOne();
                        assertRootDeleteLanded(storage, control, consumer, rows, peer, null);
                        assertThat(profiledRootDeletes(target, application, original)).isPositive();
                        return;
                    }
                    boolean before = window == RootDeleteWindow.BEFORE_TARGET;
                    String point = before ? "failCommand" : HOLD;
                    String namespace = database + "." + TABLE;
                    var rule = before
                            ? new Document("failCommands", List.of("delete")).append("namespace", namespace)
                                    .append("blockConnection", true).append("blockTimeMS", 30000).append("errorCode", 13)
                            : new Document("commands", List.of("delete")).append("ns", namespace);
                    var start = admin.runCommand(new Document("configureFailPoint", point)
                            .append("mode", "alwaysOn").append("data", rule));
                    try {
                        assertThat(sql.executeUpdate("DELETE FROM MOVE_RECOVERY WHERE ROW_ID=51")).isOne();
                        admin.runCommand(new Document("waitForFailPoint", point)
                                .append("timesEntered", start.get("count", Number.class).longValue() + 1)
                                .append("maxTimeMS", BOUND.toMillis()));
                        assertThat(rows.find(new Document("ID", 101)).first()).isEqualTo(before ? original : null);
                        assertThat(rows.find(new Document("ID", 102)).first()).isEqualTo(peer);
                        try (var log = new NativeSrsDocuments(storage)) {
                            assertThat(rootProgress(log, consumer)).isZero();
                            assertThat(log.largestSequence(consumer.getString("chain"), TABLE)).isEqualTo(1);
                        }
                        String receiptPrefix = java.util.Base64.getUrlEncoder().withoutPadding().encodeToString(
                                io.tapstate.core.common.NestDeleteReceiptKey.PREFIX
                                        .getBytes(java.nio.charset.StandardCharsets.UTF_16BE));
                        var receiptScope = new Document("_id.placement.scope.pipelineId", PIPELINE)
                                .append("_id.key", new Document("$regex", "^" + receiptPrefix));
                        var receipts = SystemCollections.CACHE_NEST_STATE.on(cache).find(receiptScope);
                        assertThat(receipts.into(new ArrayList<>())).anySatisfy(receipt -> {
                            assertThat(receipt).containsEntry("formatVersion", 2);
                            assertThat(receipt.get("state")).isInstanceOfSatisfying(org.bson.types.Binary.class,
                                    state -> assertThat(new String(state.getData(), java.nio.charset.StandardCharsets.US_ASCII))
                                            .endsWith("/" + original.getObjectId("_id").toHexString()));
                        });
                        boot = originalBoot(storage, cache);
                        first.kill();
                    } finally {
                        admin.runCommand(new Document("configureFailPoint", point).append("mode", "off"));
                    }
                }
                awaitOriginalBootExpired(storage, cache, boot);
                Document replacement = null;
                if (window == RootDeleteWindow.AFTER_TARGET_WITH_REPLACEMENT) {
                    replacement = new Document(original);
                    replacement.put("_id", new org.bson.types.ObjectId());
                    rows.insertOne(replacement);
                }
                long previousDeletes = profiledRootDeletes(target, application, original);
                try (var restarted = Tiers.REAL_PROCESS.launch(storage)) {
                    var control = new ControlPlane(restarted.baseUrl());
                    storage.loginAndAwaitBusiness(control);
                    assertRootDeleteLanded(storage, control, consumer, rows, peer, replacement);
                    assertThat(profiledRootDeletes(target, application, original)).isGreaterThan(previousDeletes);
                }
            }
        }
    }

    private static long rootProgress(NativeSrsDocuments log, Document consumer) {
        var offset = log.consumerOffset(consumer.getString("chain"), consumer.getString("consumer"));
        if (offset == null) return -1;
        return offset.getList("ringDoneThrough", Document.class).stream()
                .filter(table -> TABLE.equals(table.getString("table")))
                .mapToLong(table -> table.getLong("sequence")).findFirst().orElse(-1);
    }

    private static void assertRootDeleteLanded(PreparedNativeStore storage, ControlPlane control, Document consumer,
            MongoCollection<Document> rows, Document peer, Document replacement) {
        try (var log = new NativeSrsDocuments(storage)) {
            Await.until("target confirmation to release the original deletion", BOUND,
                    () -> rootProgress(log, consumer) >= 1,
                    () -> control.pipelineStatus(PIPELINE) + ", root position " + rootProgress(log, consumer));
            assertThat(control.failure(PIPELINE)).isEmpty();
            assertThat(rows.find().sort(new Document("ID", 1)).into(new ArrayList<>()))
                    .containsExactlyElementsOf(replacement == null ? List.of(peer) : List.of(replacement, peer));
        }
    }

    private static long profiledRootDeletes(MongoDatabase target, String application, Document original) {
        return target.getCollection("system.profile")
                .find(new Document("appName", application).append("ns", target.getName() + "." + TABLE)
                        .append("op", "remove")).into(new ArrayList<>()).stream()
                .filter(profile -> profile.toJson().contains(original.getObjectId("_id").toHexString())).count();
    }

    private static void verifyRecovery(Crash crash) throws Exception {
        verifyRecovery(crash, false);
    }

    private static void verifyRecovery(Crash crash, boolean replaceToken) throws Exception {
        verifyRecovery(crash, replaceToken, "move_recovery_" + UUID.randomUUID().toString().replace("-", ""), null);
    }

    static void verifySharedNestRetirement(String database, String targetUri) throws Exception {
        verifyRecovery(Crash.SHARED_NEST_CONFIRMED, false, database, targetUri);
    }

    private static void verifyRecovery(Crash crash, boolean replaceToken, String database, String externalUri)
            throws Exception {
        boolean explicit = crash != Crash.INFERRED_UNACKED;
        boolean confirmed = crash.confirmed();
        boolean handover = crash == Crash.NEST_HANDOVER_UNACKED;
        DockerGate.require();
        String connector = explicit ? "mongodb-atlas" : "mongodb";
        boolean needsReplicaSink = crash.nested() && crash.shared();
        RealConnectorGate.require("mysql", connector);
        if (needsReplicaSink) {
            RealConnectorGate.require("mongodb");
        }
        var mysql = SharedMySql.settings(database);
        boolean profileTarget = externalUri == null;
        try (var connection = SharedMySql.connect(mysql); Statement sql = connection.createStatement();
                var faultServer = handover ? NetworkedMongo.startForHostWithTestCommands() : NetworkedMongo.startWithTestCommands();
                var storage = (confirmed ? PreparedNativeStore.createOn(faultServer) : PreparedNativeStore.create())
                        .retainingConnectorDirectory();
                var targetClient = MongoClients.create(profileTarget ? faultServer.uriForThisHost(database) : externalUri);
                AutoCloseable cleanup = () -> {
                    if (externalUri != null) ExplicitTargetKeyIT.dropDatabaseOrCollections(targetClient, database);
                };
                var configClient = MongoClients.create(storage.configurationUri());
                var cacheClient = MongoClients.create(storage.cacheUri())) {
            sql.execute(explicit
                    ? "CREATE TABLE MOVE_RECOVERY (ID INT NOT NULL UNIQUE, VAL INT, ROW_ID INT PRIMARY KEY)"
                    : "CREATE TABLE MOVE_RECOVERY (ID INT PRIMARY KEY, VAL INT)");
            sql.executeUpdate(explicit ? "INSERT INTO MOVE_RECOVERY VALUES (1, 20, 101)"
                    : "INSERT INTO MOVE_RECOVERY VALUES (1, 20)");
            if (crash.nested()) {
                sql.execute("CREATE TABLE MOVE_ITEMS (ITEM_ID INT PRIMARY KEY, PARENT_ID INT NOT NULL)");
                sql.executeUpdate("INSERT INTO MOVE_ITEMS VALUES (7, 101)");
            }
            String application = "move-recovery-" + database;
            String targetUri = profileTarget ? faultServer.uriForThisHost(database) + "&appName=" + application : externalUri;
            var targetDatabase = targetClient.getDatabase(database);
            var rows = targetDatabase.getCollection(TABLE);
            if (explicit) prepareBusinessIndexes(targetDatabase);
            // Confirmed moves stall on CONFIG cleanup. The managed destination needs only ordinary data access.
            var admin = (confirmed ? configClient : targetClient).getDatabase("admin");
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
                if (needsReplicaSink) {
                    control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                }
                var definitions = workspace(mysql, targetUri, PIPELINE, "recovery-mongo", connector, crash);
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

                if (replaceToken) {
                    // Keep a real subscriber behind the move so retention cannot trim its confirmed record.
                    String follower = PIPELINE + "_lagging";
                    String followerDatabase = database + "_lagging";
                    var copy = targetClient.getDatabase(followerDatabase);
                    prepareBusinessIndexes(copy);
                    control.apply(workspace(mysql, faultServer.uriForThisHost(followerDatabase), follower,
                            "lagging-mongo", connector, crash));
                    control.lifecycle(follower, LifecycleVerb.START);
                    Await.until("second subscriber to land its snapshot", BOUND,
                            () -> copy.getCollection(TABLE).countDocuments(new Document("ID", 1)) == 1
                                    && !control.snapshotTables(follower).isEmpty()
                                    && control.snapshotTables(follower).values().stream().allMatch(table -> table.landed()),
                            () -> control.pipelineStatus(follower).toString());
                    control.stop(follower, false);
                    Await.until("second subscriber to retain its earlier position", BOUND,
                            () -> "STOPPED".equals(control.pipelineStatus(follower).get("displayState")),
                            () -> control.pipelineStatus(follower).toString());
                }
                if (profileTarget) targetDatabase.runCommand(new Document("profile", 2));
                sql.executeUpdate("UPDATE MOVE_RECOVERY SET VAL=21 WHERE ID=1");
                Await.until("the CDC canary to finish its real target command", BOUND,
                        () -> rows.countDocuments(new Document("ID", 1).append("VAL", 21)) == 1
                                && (!profileTarget || targetWrites(targetDatabase, database, application) > 0),
                        () -> control.pipelineStatus(PIPELINE).toString());
                var originalId = rows.find(new Document("ID", 1)).first().get("_id");
                String fault = confirmed ? "failCommand" : HOLD;
                Document rule;
                if (confirmed) {
                    // The CONFIG delete follows both durable floors. Fail it even if the server outlives the client.
                    rule = new Document("failCommands", List.of("delete"))
                            .append("namespace", windows.getNamespace().getFullName())
                            .append("blockConnection", true).append("blockTimeMS", 10000).append("errorCode", 13);
                } else if (explicit) {
                    // The Atlas move commits both writes together. Hold its reply after the transaction
                    // commits on the per-test target, so another client can observe the full move.
                    rule = new Document("commands", List.of("commitTransaction"));
                } else {
                    rule = new Document("ns", database + "." + TABLE).append("commands", List.of("update"));
                }
                var hold = admin.runCommand(new Document("configureFailPoint", fault).append("mode", "alwaysOn")
                        .append("data", rule));
                long entered = hold.get("count", Number.class).longValue();
                try {
                    assertThat(sql.executeUpdate(handover
                            ? "UPDATE MOVE_RECOVERY SET ID=2, ROW_ID=303 WHERE ID=1"
                            : "UPDATE MOVE_RECOVERY SET ID=2 WHERE ID=1")).isEqualTo(1);
                    admin.runCommand(new Document("waitForFailPoint", fault)
                            .append("timesEntered", entered + 1).append("maxTimeMS", BOUND.toMillis()));
                    Await.until("the move to be committed before the crash", BOUND,
                            () -> rows.countDocuments(new Document("ID", 2).append("VAL", 21)) == 1
                                    && rows.countDocuments(new Document("ID", 1)) == 0,
                            () -> rows.find().into(new ArrayList<>()).toString());
                    var moved = explicit
                            ? rows.find(new Document("ID", 2)).first()
                            : rows.find(new Document("_id", originalId)).first();
                    assertThat(moved).containsEntry("ID", 2L);
                    if (explicit) assertThat(moved).containsEntry("ROW_ID", handover ? 303L : 101L);
                    if (handover) {
                        assertThat(moved.getList("items", Document.class)).isEmpty();
                    } else if (crash.nested()) {
                        assertThat(moved.getList("items", Document.class)).singleElement()
                                .satisfies(item -> assertThat(item).containsEntry("ITEM_ID", 7L));
                    }
                    pending = windows.find(new Document("_id", PIPELINE)).first();
                    assertThat(pending).as("the original CONFIG interval must still exist").isNotNull();
                    originalBoot = originalBoot(storage, cacheClient.getDatabase(storage.cacheDatabase()));
                    first.kill();
                } finally {
                    admin.runCommand(new Document("configureFailPoint", fault).append("mode", "off"));
                }
            } finally {
                first.close();
            }
            assertThat(windows.find(new Document("_id", PIPELINE)).first()).isEqualTo(pending);
            awaitOriginalBootExpired(storage, cacheClient.getDatabase(storage.cacheDatabase()), originalBoot);

            if (confirmed || crash.shared()) {
                assertThat(windows.find(new Document("_id", PIPELINE)).first()).isEqualTo(pending);
                assertThat(pending.getList("ranges", Document.class)).singleElement().satisfies(range -> {
                    assertThat(range).containsEntry("table", TABLE).containsKey("privateCapture");
                    if (crash.shared()) assertThat(range.get("privateCapture")).isNull();
                    else assertThat(range.getString("privateCapture")).isNotBlank();
                });
            }

            if (replaceToken) {
                var range = pending.getList("ranges", Document.class).getFirst();
                String ring = io.tapstate.runtime.srs.SrsRingbuffer.ringName(range.getString("chain"), TABLE);
                var events = SystemCollections.SRS_EVENTS.on(cacheClient.getDatabase(storage.cacheDatabase()));
                var atMove = new Document("_id.ring", ring).append("_id.seq", range.get("last"));
                assertThat(events.updateOne(atMove, new Document("$set", new Document("srcToken", "other-position")))
                        .getModifiedCount()).as("retained log entry for the confirmed move").isOne();
            }

            // A separate legitimate writer reuses A while Tapstate is down. Its source row agrees with it.
            if (handover) {
                // The child joins the moved order only after its foreign key changes.
                assertThat(sql.executeUpdate("UPDATE MOVE_ITEMS SET PARENT_ID=303 WHERE ITEM_ID=7")).isOne();
            }
            long replacementRoot = handover ? 101L : 202L;
            assertThat(sql.executeUpdate(explicit ? "INSERT INTO MOVE_RECOVERY VALUES (1, 99, " + replacementRoot + ")"
                    : "INSERT INTO MOVE_RECOVERY VALUES (1, 99)")).isEqualTo(1);
            var replacement = new Document("ID", 1).append("VAL", 99);
            if (explicit) replacement.append("ROW_ID", replacementRoot);
            rows.insertOne(replacement);
            List<Document> preserved = rows.find().sort(new Document("ID", 1)).into(new ArrayList<>());
            assertThat(preserved).hasSize(2);
            long writesBeforeRestart = profileTarget ? targetWrites(targetDatabase, database, application) : 0;
            try (var restarted = Tiers.REAL_PROCESS.launch(storage)) {
                var control = new ControlPlane(restarted.baseUrl());
                storage.loginAndAwaitBusiness(control);
                if (confirmed && !replaceToken) {
                    verifyConfirmedResume(control, sql, rows, windows, preserved, crash.nested());
                    return;
                }
                Await.until("the replacement execution to refuse the ambiguous move before writing", BOUND,
                        () -> control.failure(PIPELINE).filter(failure -> failure.code().equals("TS0480043")).isPresent(),
                        () -> control.pipelineStatus(PIPELINE).toString());
                assertThat(targetWrites(targetDatabase, database, application)).isEqualTo(writesBeforeRestart);
                assertThat(rows.find().sort(new Document("ID", 1)).into(new ArrayList<>())).isEqualTo(preserved);
                assertThat(windows.find(new Document("_id", PIPELINE)).first()).isEqualTo(pending);

                if (explicit) verifyBlockedReset(storage, control, crash.shared(), "FAILED");
                control.stop(PIPELINE, false);
                Await.until("the original pipeline to stop with its recovery evidence retained", BOUND,
                        () -> "STOPPED".equals(control.pipelineStatus(PIPELINE).get("displayState")),
                        () -> control.pipelineStatus(PIPELINE).toString());
                assertThat(windows.find(new Document("_id", PIPELINE)).first()).isEqualTo(pending);

                if (explicit) {
                    verifyBlockedReset(storage, control, crash.shared(), "STOPPED");
                    assertThat(windows.find(new Document("_id", PIPELINE)).first()).isEqualTo(pending);
                }

                if (replaceToken) return;

                String rebuiltId = PIPELINE + "_rebuilt";
                String rebuiltDatabase = database + "_rebuilt";
                String rebuiltApplication = application + "-rebuilt";
                String rebuiltUri = faultServer.uriForThisHost(rebuiltDatabase) + "&appName=" + rebuiltApplication;
                if (explicit) prepareBusinessIndexes(targetClient.getDatabase(rebuiltDatabase));
                var rebuilt = targetClient.getDatabase(rebuiltDatabase).getCollection(TABLE);
                control.apply(workspace(mysql, rebuiltUri, rebuiltId, "recovery-rebuilt-mongo", connector, crash));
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
                if (crash.nested()) {
                    assertThat(rebuilt.countDocuments(new Document("ID", 2).append("items.ITEM_ID", 7))).isOne();
                    assertThat(rebuilt.countDocuments(new Document("items.ITEM_ID", 7))).isOne();
                }
                assertThat(rebuilt.countDocuments(new Document("ID", 2).append("VAL", 21))).isOne();
                assertThat(rows.find().sort(new Document("ID", 1)).into(new ArrayList<>())).isEqualTo(preserved);
                assertThat(targetWrites(targetDatabase, database, application)).isEqualTo(writesBeforeRestart);
                assertThat(targetWrites(targetDatabase, database, rebuiltApplication)).isZero();
                assertThat(windows.find(new Document("_id", PIPELINE)).first()).isEqualTo(pending);
            }
        }
    }

    private static void verifyConfirmedResume(ControlPlane control, Statement sql, MongoCollection<Document> rows,
            MongoCollection<Document> windows, List<Document> preserved, boolean nested) throws Exception {
        var replacement = preserved.getFirst();
        var moved = preserved.getLast();
        assertThat(sql.executeUpdate("UPDATE MOVE_RECOVERY SET VAL=73 WHERE ROW_ID=202")).isOne();
        Await.until("the original pipeline to retire its covered interval and catch up on the reused key", BOUND, () -> {
            assertThat(control.failure(PIPELINE)).isEmpty();
            return windows.countDocuments(new Document("_id", PIPELINE)) == 0
                    && rows.countDocuments(new Document("_id", replacement.get("_id"))
                            .append("ID", 1).append("ROW_ID", 202).append("VAL", 73)) == 1;
        }, () -> control.pipelineStatus(PIPELINE).toString());
        assertThat(rows.countDocuments()).isEqualTo(2);
        assertThat(rows.find(new Document("_id", moved.get("_id"))).first()).isEqualTo(moved);
        assertThat(sql.executeUpdate("DELETE FROM MOVE_RECOVERY WHERE ROW_ID=101")).isOne();
        Await.until("a fresh delete to remove only the moved document", BOUND,
                () -> rows.countDocuments(new Document("_id", moved.get("_id"))) == 0,
                () -> control.pipelineStatus(PIPELINE).toString());
        var expected = new Document(replacement).append("ID", 1L).append("ROW_ID", 202L).append("VAL", 73L);
        if (nested) expected.append("items", List.of());
        assertThat(rows.find().into(new ArrayList<>())).containsExactly(expected);
        assertThat(control.failure(PIPELINE)).isEmpty();
    }

    private static void verifyBlockedReset(PreparedNativeStore storage, ControlPlane control, boolean shared, String state) {
        var retained = NativePipelineScopes.intent(storage, PIPELINE);
        assertThat(retained.desired().purgeState()).isFalse();
        var original = retained.scope();
        try (var documents = new NativeSrsDocuments(storage)) {
            if (shared) {
                var member = documents.pipelineMembership(PIPELINE, "recovery-mysql");
                assertThat(member).isNotNull();
                var key = member.get("_id", Document.class);
                var offset = documents.consumerOffset(key.getString("chain"), key.getString("consumer"));
                assertThat(offset).isNotNull();
                assertResetRefused(control);
                assertThat(documents.pipelineMembership(PIPELINE, "recovery-mysql")).isEqualTo(member);
                assertThat(offset.equals(documents.consumerOffset(key.getString("chain"), key.getString("consumer"))))
                        .as("original shared consumer progress").isTrue();
                assertThat(NativePipelineScopes.intent(storage, PIPELINE)).isEqualTo(retained);
                assertThat(control.pipelineStatus(PIPELINE)).containsEntry("displayState", state);
                return;
            }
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
            assertResetRefused(control);
            assertThat(NativePipelineScopes.intent(storage, PIPELINE)).isEqualTo(retained);
            assertThat(documents.directChannel(PIPELINE, "recovery-mysql", original.stateGeneration())).isEqualTo(channel);
            assertThat(documents.directBatches(key)).isEqualTo(batches);
            assertThat(control.pipelineStatus(PIPELINE)).containsEntry("displayState", state);
        }
    }

    private static void assertResetRefused(ControlPlane control) {
        var response = control.sourceRequest("POST", "/api/pipelines/" + PIPELINE + ":stop",
                Map.of("purgeState", true), null, 409);
        assertThat(((Map<?, ?>) JsonReader.parse(response.body())).get("code")).isEqualTo("TS0480043");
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
            String connector, Crash crash) {
        boolean explicit = crash != Crash.INFERRED_UNACKED;
        return Map.of("source.tap.yml", """
                version: tapstate/v1
                kind: source
                id: recovery-mysql
                connector: mysql
                config: %s
                mode: cdc
                tables: [%s]
                """.formatted(JsonWriter.write(mysql), crash.nested() ? "MOVE_RECOVERY, MOVE_ITEMS" : TABLE), "target.tap.yml", """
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
                  - { id: recovery-mysql, srs: %s }
                %sserve:
                  from: %s
                  sync:
                    - { source: %s, write_mode: upsert%s }
                """.formatted(pipelineId, crash.shared(), crash.nested() ? """
                transforms:
                  - id: assembled
                    type: nest
                    from: { orders: MOVE_RECOVERY, items: MOVE_ITEMS }
                    root:
                      from: orders
                      key: [ROW_ID]%s
                      embed:
                        - { from: items, on: { PARENT_ID: ROW_ID }, as: array, path: items, key: [ITEM_ID] }
                """.formatted(crash == Crash.NEST_HANDOVER_UNACKED ? "\n      trackKeyChanges: true" : "") : "",
                crash.nested() ? "assembled" : TABLE, targetId, explicit ? ", match_fields: [ID]" : ""));
    }
}
