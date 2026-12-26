package io.tapstate.e2e;

import com.mongodb.MongoCommandException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.adapters.pdk.ConnectorError;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.spi.store.ContentHash;
import io.tapstate.testsupport.RequiresDocker;
import org.bson.Document;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.containers.wait.strategy.WaitAllStrategy;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The checked Atlas JAR must report real source authorization failures in either runtime mode.
 * The source is an owned authenticated local replica set, separate from metadata and targets.
 * Revoking find is independent of revoking changeStream: snapshot-only still crosses without the
 * latter permission, while a CDC pipeline fails and then recovers when that one action is granted.
 * No actual Atlas user or Cloud provisioning is involved in these consumer diagnostics.
 */
@RequiresDocker
class AtlasPdkSourcePermissionsIT {

    private static final String CONNECTOR = "mongodb-atlas";
    private static final String PREIMAGE_REFUSAL_ARTIFACT =
            "515c1e4babfe252a26d3b8034072ac9eec6efaf22c258cc44afb35147a59c879";
    private static final String WATCH_WRITE_REFUSAL_ARTIFACT =
            "2f70bfe42baafcadb0c2d88042e173156c714f508d5089ce7eb8eab7edaa8e18";
    private static final String READ_PRIVILEGE_REFUSAL = "Missing privileges when read data on mongodb.";
    private static final String WRITE_PRIVILEGE_REFUSAL = "Missing privileges when write data on mongodb.";
    private static final String TABLE = "probe";
    private static final String REPLICA_SET = "pdk-permissions-rs";
    private static final String PASSWORD = "controlled-pdk-permissions-password";
    private static final Duration TIMEOUT = Duration.ofSeconds(120);
    private static final Duration DENIAL_LOG_BOUND = Duration.ofSeconds(5);

    @Container
    private static final GenericContainer<?> MONGO = authenticatedMongo();

    private static GenericContainer<?> authenticatedMongo() {
        byte[] key = new byte[64];
        new java.security.SecureRandom().nextBytes(key);
        return new GenericContainer<>(DockerImageName.parse("mongo:7.0"))
                .withLabel("tapstate.test.owner", "atlas-pdk-permissions-" + UUID.randomUUID())
                .withExposedPorts(27017)
                .withEnv("MONGO_INITDB_ROOT_USERNAME", "root")
                .withEnv("MONGO_INITDB_ROOT_PASSWORD", PASSWORD)
                .withCopyToContainer(Transferable.of(Base64.getEncoder().encode(key), 0400),
                        "/data/configdb/member.key")
                .withCommand("--replSet", REPLICA_SET, "--keyFile", "/data/configdb/member.key", "--bind_ip_all")
                .waitingFor(new WaitAllStrategy()
                        .withStrategy(Wait.forLogMessage(".*MongoDB init process complete; ready for start up.*", 1))
                        .withStrategy(Wait.forLogMessage("(?i).*waiting for connections.*", 2))
                        .withStrategy(Wait.forListeningPort()))
                .withStartupTimeout(Duration.ofSeconds(90));
    }

    private static ServerHandle launchWithProductEvents(AtlasRuntime runtime, AtlasRuntime.Mode mode) {
        List<String> sources = mode == AtlasRuntime.Mode.CLOUD
                ? List.of("--spring.main.sources=" + io.tapstate.app.LoopbackProductEventsFixture.class.getName())
                : List.of();
        return runtime.launch(Tiers.IN_PROCESS, sources);
    }

    @BeforeAll
    static void initializeCheckedReplicaSet() throws Exception {
        RealConnectorGate.require(CONNECTOR);
        var initiated = MONGO.execInContainer("mongosh", "--quiet", "--username", "root", "--password", PASSWORD,
                "--authenticationDatabase", "admin", "--eval", "rs.initiate({_id:'" + REPLICA_SET
                        + "',members:[{_id:0,host:'localhost:27017'}]})");
        assertThat(initiated.getExitCode()).as("the owned authenticated replica set initializes").isZero();
        try (MongoClient admin = MongoClients.create(uri("root", "admin"))) {
            Await.until("the authenticated source primary", Duration.ofSeconds(30),
                    () -> Boolean.TRUE.equals(admin.getDatabase("admin").runCommand(new Document("hello", 1))
                            .getBoolean("isWritablePrimary")), () -> "the source has not elected its primary");
        }
    }

    @ParameterizedTest
    @EnumSource(AtlasRuntime.Mode.class)
    void rejectedCredentialsAreHiddenInImmediateAndLatestReports(AtlasRuntime.Mode mode) throws Exception {
        String username = "p2-atlas-witness-user";
        String id = "atlas_wrong_user";
        try (var prepared = mode == AtlasRuntime.Mode.CLOUD ? PreparedNativeStore.createCloud() : PreparedNativeStore.create();
             var runtime = new AtlasRuntime(mode, prepared);
             var server = launchWithProductEvents(runtime, mode)) {
            var control = runtime.control(server, true);
            runtime.register(control, CONNECTOR);
            assertThat(control.testConnection("atlas_valid_user", CONNECTOR, settings(uri("root", "admin")))
                    .outcome()).isEqualTo("PASSED");
            var immediate = control.sourceRequest("POST", "/api/connections:test",
                    Map.of("id", id, "connectorId", CONNECTOR, "settings", settings(uri(username, "admin"))),
                    null, 200);
            var latest = control.sourceRequest("GET", "/api/connections/" + id + "/test-result",
                    null, null, 200);

            assertThat(immediate.body()).doesNotContain(username, PASSWORD);
            assertThat(latest.body()).doesNotContain(username, PASSWORD);
            var report = (Map<?, ?>) JsonReader.parse(immediate.body());
            assertThat(report.get("outcome")).isEqualTo("FAILED");
            assertThat(report.get("checks").toString()).contains("Exception authenticating", "MongoCredential<redacted>");
            assertThat((List<?>) report.get("checks")).anySatisfy(value ->
                    assertThat(((Map<?, ?>) value).get("diagnostic")).isInstanceOf(Map.class));
            assertThat(JsonReader.parse(latest.body())).isEqualTo(report);
            if (mode == AtlasRuntime.Mode.CLOUD) {
                Await.until("the managed control plane receives both connection outcomes", Duration.ofSeconds(20),
                        () -> runtime.productEventCount("data_source_connection_success") == 1
                                && runtime.productEventCount("data_source_connection_failed") == 1,
                        () -> "waiting for authenticated connection result delivery");
            }
            runtime.assertAuthenticationBoundary();
        }
    }

    @ParameterizedTest(name = "{0}/MISSING_FIND")
    @EnumSource(AtlasRuntime.Mode.class)
    void aSourceWithoutReadPermissionFailsThroughThePdkAndRecovers(AtlasRuntime.Mode mode) throws Exception {
        String suffix = suffix(mode);
        String targetDatabase = "ts_plan_prt_" + suffix;
        String targetUri = SharedMongo.replicaSetUrl(targetDatabase);
        String source = "permission_read_source";
        String target = "permission_read_target";
        String pipeline = "permission_read_pipeline";

        try (SourceUser fixture = new SourceUser("ts_plan_prs_" + suffix);
             MongoClient targetClient = MongoClients.create(targetUri);
             AutoCloseable targetCleanup = () -> targetClient.getDatabase(targetDatabase).drop();
             PreparedNativeStore prepared = mode == AtlasRuntime.Mode.ON_PREM
                     ? PreparedNativeStore.create() : PreparedNativeStore.createCloud();
             AtlasRuntime runtime = new AtlasRuntime(mode, prepared)) {
            runtime.rejectSuccessfulRuns(true);
            try (ServerHandle server = launchWithProductEvents(runtime, mode)) {
                ControlPlane control = runtime.control(server, true);
                runtime.register(control, CONNECTOR);
                control.apply(workspace(source, target, pipeline, settings(fixture.sourceUri()), targetUri, "snapshot_only"));
                control.discoverSchema(source, CONNECTOR, settings(fixture.sourceUri()));
                fixture.permissions(false, true);
                try (MongoClient reader = MongoClients.create(fixture.sourceUri())) {
                    assertDenied(() -> reader.getDatabase(fixture.database).getCollection(TABLE).find().first());
                }
                control.lifecycle(pipeline, LifecycleVerb.START);
                assertSafeCaptureFailure(control, pipeline, fixture.sourceUri(), READ_PRIVILEGE_REFUSAL);
                MongoCollection<Document> targetRows = targetClient.getDatabase(targetDatabase).getCollection(TABLE);
                assertThat(rows(targetRows)).as("a refused source read delivers no rows").isEmpty();

                fixture.permissions(true, true);
                assertThat(control.testConnection(source, CONNECTOR, settings(fixture.sourceUri())).outcome())
                        .as("the same credentials with find restored pass the real connector test").isEqualTo("PASSED");
                control.stop(pipeline, false);
                awaitState(control, pipeline, PipelineState.STOPPED);
                control.lifecycle(pipeline, LifecycleVerb.START);
                awaitRows(targetRows, Map.of("first", 10L, "second", 20L), "the restored source snapshot");
                Await.until("the restored snapshot's explicit read count", TIMEOUT,
                        () -> Long.valueOf(2).equals(control.snapshotRowsRead(pipeline).get(TABLE)),
                        () -> String.valueOf(control.snapshotRowsRead(pipeline)));
                awaitSnapshotProgress(control, pipeline);
                awaitState(control, pipeline, PipelineState.COMPLETED);
                if (mode == AtlasRuntime.Mode.CLOUD) {
                    Await.until("the first runtime attempted its completed checkpoint", Duration.ofSeconds(25),
                            runtime::sawRejectedRun, () -> "waiting for first delivery");
                    Await.until("the failed run reached Cloud", Duration.ofSeconds(25),
                            () -> runtime.productEventCount("pipeline_start_failed") + runtime.productEventCount("pipeline_run_failed") == 1, () -> "waiting for failed run");
                }
            }
            if (mode == AtlasRuntime.Mode.CLOUD) {
                int liveActivations = runtime.activationRequests();
                runtime.rejectSuccessfulRuns(false);
                try (var replacement = launchWithProductEvents(runtime, mode)) {
                    var expected = List.of("pipeline_created", "pipeline_activated", "pipeline_run_completed");
                    Await.until("replacement replays the original checkpoint key and time exactly once", TIMEOUT,
                            () -> runtime.replayedRejectedRun() && expected.stream().allMatch(name -> runtime.productEventCount(name) == 1),
                            () -> expected.stream().map(name -> name + "=" + runtime.productEventCount(name)).toList().toString());
                    var starts = runtime.productPayloads("pipeline_run_start");
                    assertThat(starts).as("both accepted Starts have their own attempt").hasSize(2);
                    var first = java.util.stream.Stream.concat(runtime.productPayloads("pipeline_start_failed").stream(),
                            runtime.productPayloads("pipeline_run_failed").stream()).findFirst().orElseThrow();
                    var retry = runtime.productPayloads("pipeline_run_completed").getFirst();
                    Await.until("the recovered attempt really started", TIMEOUT, () -> runtime.productPayloads("pipeline_start_success")
                            .stream().anyMatch(p -> retry.get("attempt_id").equals(p.get("attempt_id"))), () -> "waiting for startup");
                    assertThat(first.get("operation_id")).isInstanceOf(String.class).isEqualTo(retry.get("operation_id"));
                    assertThat(first.get("attempt_id")).isInstanceOf(String.class).isNotEqualTo(retry.get("attempt_id"));
                    assertThat(first.get("retry_count")).isEqualTo(0L);
                    assertThat(retry.get("retry_count")).isEqualTo(1L);
                    assertThat(starts).allSatisfy(start -> {
                        var terminal = start.get("retry_count").equals(0L) ? first : retry;
                        assertThat(start.get("attempt_id")).isEqualTo(terminal.get("attempt_id"));
                        assertThat(start.get("operation_id")).isEqualTo(terminal.get("operation_id"));
                        assertThat(start.get("source_type")).isEqualTo("mongodb");
                        assertThat(start.get("connector_type")).isEqualTo(CONNECTOR);
                    });
                    assertThat(first.get("duration_ms")).isInstanceOfSatisfying(Number.class,
                            duration -> assertThat(duration.longValue()).isNotNegative());
                    assertThat(List.of(first, retry).toString()).doesNotContain(PASSWORD, source, target, pipeline);
                }
                assertThat(runtime.activationRequests()).as("terminal replay sends only the run result").isEqualTo(liveActivations);
            }
            runtime.assertAuthenticationBoundary();
        }
    }

    @ParameterizedTest(name = "{0}/MISSING_CHANGE_STREAM")
    @EnumSource(AtlasRuntime.Mode.class)
    void aSourceThatCanSnapshotButCannotWatchFailsThroughThePdkAndRecovers(AtlasRuntime.Mode mode)
            throws Exception {
        String suffix = suffix(mode);
        String snapshotTargetDatabase = "ts_plan_pst_" + suffix;
        String cdcTargetDatabase = "ts_plan_pct_" + suffix;
        String snapshotTargetUri = SharedMongo.replicaSetUrl(snapshotTargetDatabase);
        String cdcTargetUri = SharedMongo.replicaSetUrl(cdcTargetDatabase);
        String snapshot = "permission_snapshot_pipeline";
        String cdc = "permission_cdc_pipeline";
        String source = "permission_cdc_source";
        String probeApp = "atlas-watch-probe-" + suffix;
        String cdcApp = "atlas-watch-cdc-" + suffix;

        try (SourceUser fixture = new SourceUser("ts_plan_pcs_" + suffix);
             MongoClient targetClient = MongoClients.create(snapshotTargetUri);
             AutoCloseable targetCleanup = () -> {
                 targetClient.getDatabase(snapshotTargetDatabase).drop();
                 targetClient.getDatabase(cdcTargetDatabase).drop();
             };
             PreparedNativeStore prepared = mode == AtlasRuntime.Mode.ON_PREM
                     ? PreparedNativeStore.create() : PreparedNativeStore.createCloud();
             AtlasRuntime runtime = new AtlasRuntime(mode, prepared);
             ServerHandle server = runtime.launch(Tiers.IN_PROCESS)) {
            fixture.permissions(true, false);
            logSourceAuthorizationDenials(fixture.admin);
            try (MongoClient reader = MongoClients.create(fixture.sourceUri() + "&appName=" + probeApp)) {
                MongoCollection<Document> sourceRows = reader.getDatabase(fixture.database).getCollection(TABLE);
                assertThat(rows(sourceRows)).containsExactlyInAnyOrderEntriesOf(Map.of("first", 10L, "second", 20L));
                assertDenied(() -> {
                    try (var cursor = reader.getDatabase(fixture.database).watch().cursor()) {
                        cursor.tryNext();
                    }
                });
            }
            assertWatchDenials(fixture.database, probeApp, new Date(0));
            ControlPlane control = runtime.control(server, true);
            runtime.register(control, CONNECTOR);
            control.apply(workspace("permission_snapshot_source", "permission_snapshot_target", snapshot,
                    settings(fixture.sourceUri()), snapshotTargetUri, "snapshot_only"));
            control.discoverSchema("permission_snapshot_source", CONNECTOR, settings(fixture.sourceUri()));
            control.lifecycle(snapshot, LifecycleVerb.START);
            MongoCollection<Document> snapshotRows = targetClient.getDatabase(snapshotTargetDatabase).getCollection(TABLE);
            awaitRows(snapshotRows, Map.of("first", 10L, "second", 20L), "the actual snapshot without changeStream");
            Await.until("the snapshot-only source's explicit read count", TIMEOUT,
                    () -> Long.valueOf(2).equals(control.snapshotRowsRead(snapshot).get(TABLE)),
                    () -> String.valueOf(control.snapshotRowsRead(snapshot)));
            awaitSnapshotProgress(control, snapshot);
            awaitState(control, snapshot, PipelineState.COMPLETED);

            // Exercise watch authorization independently of the permission to prepare pre-images.
            String cdcUri = fixture.sourceUri() + "&appName=" + cdcApp;
            var cdcSettings = Map.<String, Object>of("isUri", true, "uri", cdcUri, "preImage", false);
            control.apply(workspace(source, "permission_cdc_target", cdc, cdcSettings, cdcTargetUri,
                    "snapshot_and_cdc"));
            control.discoverSchema(source, CONNECTOR, cdcSettings);
            Date beforeCdc = fixture.admin.getDatabase("admin").runCommand(new Document("hello", 1)).getDate("localTime");
            control.lifecycle(cdc, LifecycleVerb.START);
            // Both upstream inputs report a read refusal in ON_PREM. The locked input uses the write diagnostic.
            String expectedDetail = mode == AtlasRuntime.Mode.CLOUD || WATCH_WRITE_REFUSAL_ARTIFACT.equals(atlasArtifactHash())
                    ? WRITE_PRIVILEGE_REFUSAL : READ_PRIVILEGE_REFUSAL;
            assertSafeCaptureFailure(control, cdc, fixture.sourceUri(), expectedDetail);
            assertWatchDenials(fixture.database, cdcApp, beforeCdc);

            fixture.permissions(true, true);
            control.stop(cdc, false);
            awaitState(control, cdc, PipelineState.STOPPED);
            control.lifecycle(cdc, LifecycleVerb.START);
            MongoCollection<Document> cdcRows = targetClient.getDatabase(cdcTargetDatabase).getCollection(TABLE);
            awaitRows(cdcRows, Map.of("first", 10L, "second", 20L), "the recovered CDC source snapshot");
            String beforeChange = Await.answered("the recovered snapshot ACK", TIMEOUT,
                    () -> control.durablePosition(cdc, TABLE));
            fixture.admin.getDatabase(fixture.database).getCollection(TABLE).updateOne(new Document("_id", "second"),
                    new Document("$set", new Document("value", 21)));
            awaitRows(cdcRows, Map.of("first", 10L, "second", 21L), "a real change after permission recovery");
            Await.answered("a new target ACK for the permitted change stream", TIMEOUT,
                    () -> control.durablePosition(cdc, TABLE).filter(value -> !value.equals(beforeChange)));
            assertThat(rows(snapshotRows)).as("the stopped snapshot-only pipeline cannot tail the update")
                    .containsExactlyInAnyOrderEntriesOf(Map.of("first", 10L, "second", 20L));
            runtime.assertAuthenticationBoundary();
            control.stop(cdc, false);
            awaitState(control, cdc, PipelineState.STOPPED);
        }
    }

    @ParameterizedTest(name = "shared capture: {0}")
    @ValueSource(booleans = {false, true})
    void missingPreImagePreparationPrivilegeKeepsTheOriginalRefusal(boolean shared) throws Exception {
        String artifactHash = atlasArtifactHash();
        String suffix = suffix(AtlasRuntime.Mode.ON_PREM);
        String targetDatabase = "ts_plan_preimage_target_" + suffix;
        String targetUri = SharedMongo.replicaSetUrl(targetDatabase);
        String pipeline = "permission_preimage_pipeline";
        String source = "permission_preimage_source";
        try (SourceUser fixture = new SourceUser("ts_plan_preimage_source_" + suffix);
             MongoClient targetClient = MongoClients.create(targetUri);
             AutoCloseable targetCleanup = () -> targetClient.getDatabase(targetDatabase).drop();
             PreparedNativeStore prepared = PreparedNativeStore.create();
             AtlasRuntime runtime = new AtlasRuntime(AtlasRuntime.Mode.ON_PREM, prepared);
             ServerHandle server = runtime.launch(Tiers.IN_PROCESS)) {
            fixture.permissions(true, true);
            logSourceAuthorizationDenials(fixture.admin);
            try (MongoClient reader = MongoClients.create(fixture.sourceUri())) {
                assertDenied(() -> reader.getDatabase(fixture.database).runCommand(new Document("collMod", TABLE)
                        .append("changeStreamPreAndPostImages", new Document("enabled", true))));
            }
            Await.until("the direct collMod refusal in the database command log", DENIAL_LOG_BOUND,
                    () -> collModDenials(fixture.database) == 1,
                    () -> "denied collMod commands=" + collModDenials(fixture.database));
            long before = collModDenials(fixture.database);
            var control = runtime.control(server, true);
            runtime.register(control, CONNECTOR);
            var policy = Map.<String, Object>of("enabled", true, "intervalMillis", 1000L,
                    "maxDurationMillis", 10000L);
            assertThat(control.replaceRetrySettings(0, policy).statusCode()).isEqualTo(200);
            var sourceSettings = Map.<String, Object>of("isUri", true, "uri", fixture.sourceUri(), "preImage", true);
            var definitions = workspace(source, "permission_preimage_target", pipeline, sourceSettings, targetUri,
                    "snapshot_and_cdc");
            definitions.computeIfPresent(pipeline + ".tap.yml", (filename, yaml) ->
                    yaml.replace("source: " + source + "\n", "source: [ { id: " + source + ", srs: " + shared + " } ]\n"));
            control.apply(definitions);
            control.discoverSchema(source, CONNECTOR, sourceSettings);
            control.lifecycle(pipeline, LifecycleVerb.START);
            try {
                Await.until("the permanent PreImage preparation refusal to become terminal", Duration.ofSeconds(35),
                        () -> control.state(pipeline).filter(PipelineState.FAILED::equals).isPresent(),
                        () -> "state=" + control.state(pipeline) + ", logs=" + control.logs(pipeline));
                String published = awaitPublishedFailure(control, pipeline);
                assertPreImageRefusal(published, artifactHash, fixture.sourceUri());

                assertThat(runtime.stopPublishingObservationsAndAwaitWorkers(server)).isPositive();
                try (var mongo = MongoClients.create(prepared.cacheUri())) {
                    var observations = SystemCollections.CACHE_PIPELINE_OBSERVATION
                            .on(mongo.getDatabase(prepared.cacheDatabase()));
                    assertThat(observations.deleteMany(new Document("pipelineId", pipeline)).getDeletedCount())
                            .isPositive();
                }
                String fromCheckpoint = control.sourceRequest("GET", "/api/pipelines/" + pipeline + "/status",
                        null, null, 200).body();
                assertThat(((Map<?, ?>) JsonReader.parse(fromCheckpoint)).containsKey("observedAt")).isFalse();
                assertPreImageRefusal(fromCheckpoint, artifactHash, fixture.sourceUri());

                long attempts = collModDenials(fixture.database) - before;
                System.out.println("PREIMAGE_DENIED_COMMANDS shared=" + shared + " count=" + attempts);
                if (PREIMAGE_REFUSAL_ARTIFACT.equals(artifactHash)) {
                    assertThat(attempts).as("the known read refusal must not repeat collMod").isOne();
                } else {
                    assertThat(attempts).as("the source rejected a real preparation command").isPositive();
                }
            } finally {
                control.stop(pipeline, false);
            }
        }
    }

    private static String awaitPublishedFailure(ControlPlane control, String pipeline) {
        return Await.answered("a measured FAILED observation", TIMEOUT, () -> {
            var body = control.sourceRequest("GET", "/api/pipelines/" + pipeline + "/status", null, null, 200).body();
            var status = (Map<?, ?>) JsonReader.parse(body);
            return status.containsKey("observedAt") && "FAILED".equals(status.get("observedState"))
                    ? java.util.Optional.of(body) : java.util.Optional.empty();
        });
    }

    private static void assertPreImageRefusal(String status, String artifactHash, String sourceUri) {
        assertThat(status).doesNotContain(PASSWORD, sourceUri);
        var failure = (Map<?, ?>) ((Map<?, ?>) JsonReader.parse(status)).get("failure");
        assertThat(failure).as("the terminal status carries the operation failure").isNotNull();
        assertThat(failure.get("code")).isEqualTo(ConnectorError.CAPTURE_FAILED.code());
        var diagnostic = (Map<?, ?>) failure.get("diagnostic");
        assertThat(diagnostic).as("the terminal status carries the connector diagnostic").isNotNull();
        var upstream = (Map<?, ?>) diagnostic.get("cause");
        assertThat(upstream).as("the operation failure has a connector cause").isNotNull();
        if (PREIMAGE_REFUSAL_ARTIFACT.equals(artifactHash)) {
            assertThat(upstream.get("code")).isEqualTo("MONGODB370011");
            assertThat(upstream.get("originalCode")).isEqualTo("370011");
            assertThat(upstream.get("artifactSha256")).isEqualTo(artifactHash);
            assertThat(upstream.get("codeSource")).isEqualTo("connector");
        } else {
            assertThat(String.valueOf(upstream.get("code"))).isIn("370011", "MONGODB370011");
        }
        assertThat(upstream.get("arguments")).isEqualTo(List.of(TABLE));
    }

    private static void logSourceAuthorizationDenials(MongoClient admin) {
        admin.getDatabase("admin").runCommand(new Document("setParameter", 1)
                .append("logComponentVerbosity", new Document("command", new Document("verbosity", 1))
                        .append("accessControl", new Document("verbosity", 2))));
    }

    private static String atlasArtifactHash() throws IOException {
        try (var artifact = Files.newInputStream(ConnectorJars.pathFor(CONNECTOR))) {
            return ContentHash.of(artifact);
        }
    }

    private static void assertWatchDenials(String database, String appName, Date since) {
        var denials = Await.answered("a MongoDB authorization refusal for " + appName, DENIAL_LOG_BOUND, () -> {
            var events = MONGO.getLogs().lines()
                    .filter(line -> line.contains("\"id\":51800") || line.contains("\"id\":51803"))
                    .map(Document::parse).toList();
            var connections = events.stream().filter(event -> event.getInteger("id") == 51800)
                    .filter(event -> appName.equals(event.getEmbedded(List.of("attr", "doc", "application", "name"),
                            String.class)))
                    .map(event -> event.getString("ctx")).collect(Collectors.toSet());
            var commands = events.stream()
                    .filter(event -> connections.contains(event.getString("ctx")) && event.getDate("t").after(since))
                    .map(AtlasPdkSourcePermissionsIT::deniedCommand)
                    .filter(command -> command != null && database.equals(command.getString("$db")))
                    .toList();
            return commands.isEmpty() ? Optional.empty() : Optional.of(commands);
        });
        assertThat(denials).as("authorization refusals for " + appName).isNotEmpty()
                .allSatisfy(command -> assertThat(isChangeStream(command))
                        .as("each refused command is a change stream").isTrue());
    }

    private static Document deniedCommand(Document event) {
        if (event.getInteger("id") != 51803
                || !Integer.valueOf(13).equals(event.getEmbedded(List.of("attr", "errCode"), Integer.class))) {
            return null;
        }
        return event.getEmbedded(List.of("attr", "command"), Document.class);
    }

    private static boolean isChangeStream(Map<?, ?> command) {
        return command.containsKey("aggregate") && command.get("pipeline") instanceof List<?> stages
                && stages.stream().anyMatch(stage -> stage instanceof Map<?, ?> fields
                        && fields.containsKey("$changeStream"));
    }

    private static long collModDenials(String database) {
        return MONGO.getLogs().lines().filter(line -> line.contains("\"id\":51803"))
                .map(Document::parse).map(AtlasPdkSourcePermissionsIT::deniedCommand)
                .filter(command -> command != null && database.equals(command.getString("$db"))
                        && TABLE.equals(command.getString("collMod"))).count();
    }

    private static void assertSafeCaptureFailure(ControlPlane control, String pipeline, String sourceUri,
            String expectedDetail) {
        awaitState(control, pipeline, PipelineState.FAILED);
        Await.until(pipeline + " to publish its connector failure", TIMEOUT,
                () -> control.failureCode(pipeline).isPresent(), () -> control.logs(pipeline));
        assertThat(control.failureCode(pipeline)).contains(ConnectorError.CAPTURE_FAILED.code());
        String body = control.sourceRequest("GET", "/api/pipelines/" + pipeline + "/status", null, null, 200).body();
        assertThat(body).doesNotContain(PASSWORD, sourceUri);
        Object parsed = JsonReader.parse(body);
        assertThat(parsed).isInstanceOf(Map.class);
        Map<?, ?> failure = (Map<?, ?>) ((Map<?, ?>) parsed).get("failure");
        assertThat(failure).isNotNull();
        assertThat(failure.get("code")).isEqualTo(ConnectorError.CAPTURE_FAILED.code());
        assertThat(failure.get("params")).isInstanceOf(Map.class);
        var params = (Map<String, Object>) failure.get("params");
        assertThat(params).containsEntry("connector", CONNECTOR);
        assertThat(params.get("detail")).isInstanceOfSatisfying(String.class,
                detail -> assertThat(detail).startsWith(expectedDetail));
        assertThat(control.logs(pipeline)).doesNotContain(PASSWORD, sourceUri);
        System.out.println("PERMISSION_DIAGNOSTIC " + JsonWriter.write(Map.of(
                "pipeline", pipeline, "code", failure.get("code"), "detail", params.get("detail"))));
    }

    private static void awaitState(ControlPlane control, String pipeline, PipelineState state) {
        Await.until(pipeline + " to reach " + state, TIMEOUT,
                () -> control.state(pipeline).filter(state::equals).isPresent(),
                () -> "state=" + control.state(pipeline) + ", logs=" + control.logs(pipeline));
    }

    private static void awaitSnapshotProgress(ControlPlane control, String pipeline) {
        var load = Await.answered("the completed snapshot progress", TIMEOUT,
                () -> control.initialLoad(pipeline).filter(progress -> "COMPLETED".equals(progress.get("phase"))));
        assertThat(load.get("runKey")).asString().startsWith("execution:" + pipeline + ":");
        var tables = (Map<?, ?>) load.get("tables");
        var progress = (Map<?, ?>) tables.get(TABLE);
        assertThat(progress.get("stage")).isEqualTo("LANDED");
        assertThat(((Number) progress.get("rowsRead")).longValue()).isEqualTo(2L);
        assertThat(control.state(pipeline)).as("the successful snapshot has a healthy current observation")
                .hasValueSatisfying(state -> assertThat(state).isNotEqualTo(PipelineState.FAILED));
    }

    private static void awaitRows(MongoCollection<Document> collection, Map<String, Long> expected, String phase) {
        Await.until(phase, TIMEOUT, () -> rows(collection).equals(expected), () -> "target=" + rows(collection));
    }

    private static Map<String, Long> rows(MongoCollection<Document> collection) {
        Map<String, Long> result = new TreeMap<>();
        for (Document row : collection.find()) result.put(row.getString("_id"), ((Number) row.get("value")).longValue());
        return result;
    }

    private static String suffix(AtlasRuntime.Mode mode) {
        return mode.name().toLowerCase(java.util.Locale.ROOT) + "_" + UUID.randomUUID().toString().substring(0, 8);
    }

    private static Map<String, Object> settings(String uri) {
        return Map.of("isUri", true, "uri", uri);
    }

    private static Map<String, String> workspace(String source, String target, String pipeline,
            Map<String, Object> sourceSettings, String targetUri, String readMode) {
        Map<String, String> resources = new LinkedHashMap<>();
        resources.put(source + ".tap.yml", """
                version: tapstate/v1
                kind: source
                id: %s
                connector: mongodb-atlas
                config: %s
                mode: %s
                tables: [ probe ]
                """.formatted(source, JsonWriter.write(sourceSettings),
                "snapshot_only".equals(readMode) ? "snapshot" : "cdc"));
        resources.put(target + ".tap.yml", """
                version: tapstate/v1
                kind: source
                id: %s
                connector: mongodb-atlas
                config: %s
                """.formatted(target, JsonWriter.write(settings(targetUri))));
        resources.put(pipeline + ".tap.yml", Workspaces.pipelineYaml(pipeline, source, target, TABLE)
                .replace("read_mode: snapshot_and_cdc", "read_mode: " + readMode));
        return resources;
    }

    private static void assertDenied(Runnable action) {
        assertThatThrownBy(action::run).isInstanceOfSatisfying(MongoCommandException.class,
                failure -> assertThat(failure.getErrorCode()).isEqualTo(13));
    }

    private static String uri(String user, String database) {
        return "mongodb://" + user + ":" + PASSWORD + "@" + MONGO.getHost() + ":" + MONGO.getMappedPort(27017)
                + "/" + database + "?replicaSet=" + REPLICA_SET + "&directConnection=true&authSource=admin";
    }

    /** A role per case prevents one test's permission update from changing another reader. */
    private static final class SourceUser implements AutoCloseable {
        private final MongoClient admin = MongoClients.create(uri("root", "admin"));
        private final String database;
        private final String user;
        private boolean roleCreated;
        private boolean userCreated;

        SourceUser(String database) {
            this.database = database;
            user = database + "_reader";
            try {
                admin.getDatabase(database).getCollection(TABLE).insertMany(List.of(
                        new Document("_id", "first").append("value", 10),
                        new Document("_id", "second").append("value", 20)));
                permissions(true, true);
                admin.getDatabase("admin").runCommand(new Document("createUser", user).append("pwd", PASSWORD)
                        .append("roles", List.of(new Document("role", "source_reader").append("db", database))));
                userCreated = true;
            } catch (RuntimeException | Error failure) {
                try { close(); } catch (RuntimeException cleanup) { failure.addSuppressed(cleanup); }
                throw failure;
            }
        }

        String sourceUri() {
            return uri(user, database);
        }

        void permissions(boolean find, boolean changeStream) {
            List<String> actions = new ArrayList<>(List.of("listCollections", "listIndexes", "collStats",
                    "dbStats", "killCursors"));
            if (find) actions.add("find");
            if (changeStream) actions.add("changeStream");
            admin.getDatabase(database).runCommand(new Document(roleCreated ? "updateRole" : "createRole", "source_reader")
                    .append("roles", List.of()).append("privileges", List.of(new Document("resource",
                            new Document("db", database).append("collection", "")).append("actions", actions))));
            roleCreated = true;
        }

        @Override
        public void close() {
            RuntimeException failed = null;
            try {
                if (userCreated) admin.getDatabase("admin").runCommand(new Document("dropUser", user));
            } catch (RuntimeException failure) {
                failed = failure;
            }
            try {
                if (roleCreated) admin.getDatabase(database).runCommand(new Document("dropRole", "source_reader"));
            } catch (RuntimeException failure) {
                if (failed == null) failed = failure;
                else failed.addSuppressed(failure);
            }
            try {
                admin.getDatabase(database).drop();
            } catch (RuntimeException failure) {
                if (failed == null) failed = failure;
                else failed.addSuppressed(failure);
            } finally {
                admin.close();
            }
            if (failed != null) throw failed;
        }
    }
}
