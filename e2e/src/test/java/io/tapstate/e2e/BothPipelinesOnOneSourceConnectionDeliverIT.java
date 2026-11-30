package io.tapstate.e2e;

import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.common.JsonReader;
import io.tapstate.testsupport.DockerGate;

import org.bson.Document;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/** Proves that each pipeline consuming one physical source connection receives its snapshot. */
class BothPipelinesOnOneSourceConnectionDeliverIT {

    private static final String TABLE = "orders";
    private static final long SEEDED_ROWS = 5;

    @BeforeAll
    static void requireDockerAndRealConnectors() {
        DockerGate.require();
        RealConnectorGate.require("mysql", "mongodb");
    }

    @Test
    void bothPipelinesOnOneSourceConnectionDeliverTheirSnapshot() throws Exception {
        Map<String, Object> mysql = SharedMySql.settings("two_pipeline_source");
        seed(mysql);

        String firstTargetUri = SharedMongo.replicaSetUrl("two_pipeline_first_target");
        String secondTargetUri = SharedMongo.replicaSetUrl("two_pipeline_second_target");
        try (PreparedNativeStore storage = PreparedNativeStore.create();
                ServerHandle server = Tiers.IN_PROCESS.launch(storage);
                MongoEndpoints mongo = new MongoEndpoints()) {
            ControlPlane control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector("mysql", ConnectorJars.bytesFor("mysql"));
            control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));

            control.apply(workspace(mysql, firstTargetUri, secondTargetUri));
            control.discoverSchema("first_source", "mysql", mysql);
            control.discoverSchema("second_source", "mysql", mysql);

            control.lifecycle("first_pipeline", LifecycleVerb.START);
            control.lifecycle("second_pipeline", LifecycleVerb.START);

            EndpointAddress firstTarget = EndpointAddress.uri(firstTargetUri);
            EndpointAddress secondTarget = EndpointAddress.uri(secondTargetUri);
            Await.until(
                    "the first pipeline to deliver all source rows",
                    () -> count(mongo, firstTarget) == SEEDED_ROWS,
                    () -> reading(control, mongo, firstTarget, secondTarget));
            Await.until(
                    "the second pipeline on the same source connection to deliver all source rows",
                    Duration.ofSeconds(30),
                    () -> count(mongo, secondTarget) == SEEDED_ROWS,
                    () -> reading(control, mongo, firstTarget, secondTarget));
        }
    }

    @Test
    void concurrentReaderWaitsForThePreparedCaptureAndKeepsItsCheckpoint() throws Exception {
        Map<String, Object> mysql = SharedMySql.settings("shared_capture_origin_startup");
        seed(mysql);
        String firstTargetUri = SharedMongo.replicaSetUrl("shared_capture_first_target");
        String secondTargetUri = SharedMongo.replicaSetUrl("shared_capture_second_target");
        var firstTarget = EndpointAddress.uri(firstTargetUri);
        var secondTarget = EndpointAddress.uri(secondTargetUri);
        try (var storage = PreparedNativeStore.create();
                var server = InProcessServer.startPrepared(storage);
                var raw = MongoClients.create(storage.configurationUri());
                var mongo = new MongoEndpoints()) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector("mysql", ConnectorJars.bytesFor("mysql"));
            control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
            control.apply(workspace(mysql, firstTargetUri, secondTargetUri));
            control.discoverSchema("first_source", "mysql", mysql);
            control.discoverSchema("second_source", "mysql", mysql);

            var config = raw.getDatabase(storage.configurationDatabase());
            var chains = SystemCollections.SRS_CHAINS.on(raw.getDatabase(storage.cacheDatabase()));
            var entered = new CountDownLatch(1);
            var heldCoordinator = new AtomicReference<Object>();
            Document reservedChain;
            try (var barrier = server.beforeResolvingSharedCaptureSource("first_source", coordinator -> {
                heldCoordinator.set(coordinator);
                entered.countDown();
                long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
                try {
                    // Let the other Pipeline enter its own actuation while the first source is paused.
                    while (heldCoordinator.get() != null) {
                        long remaining = deadline - System.nanoTime();
                        if (remaining <= 0) throw new AssertionError("source initialization barrier did not release");
                        TimeUnit.NANOSECONDS.timedWait(coordinator, remaining);
                    }
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError("source initialization barrier was interrupted", interrupted);
                }
            })) {
                try {
                    control.lifecycle("first_pipeline", LifecycleVerb.START);
                    assertThat(entered.await(20, TimeUnit.SECONDS)).as("the first capture was prepared").isTrue();
                    assertThat(SystemCollections.CAPTURE_PREPARATIONS.on(config).countDocuments()).isOne();
                    assertThat(SystemCollections.PDK_NOTE_ORIGINS.on(config).countDocuments(
                            new Document("_id.namespace", new Document("$regex", "^pdk[.]chain[.]")))).isZero();
                    assertThat(chains.countDocuments()).isOne();
                    reservedChain = chains.find().first();
                    assertThat(reservedChain).isNotNull().containsEntry("epoch", 0L);
                    control.lifecycle("second_pipeline", LifecycleVerb.START);
                    Await.until("the concurrent reader to wait for the unfinished origin", Duration.ofSeconds(15), () -> {
                        assertThat(control.failureCode("second_pipeline"))
                                .as("the concurrent reader's first failure").isEmpty();
                        return waitingForCapture(control);
                    }, () -> reading(control, mongo, firstTarget, secondTarget));
                } finally {
                    var coordinator = heldCoordinator.getAndSet(null);
                    if (coordinator != null) {
                        synchronized (coordinator) { coordinator.notifyAll(); }
                    }
                }
            }

            Await.until("both readers to deliver using the original capture", () -> count(mongo, firstTarget) == SEEDED_ROWS
                    && count(mongo, secondTarget) == SEEDED_ROWS, () -> reading(control, mongo, firstTarget, secondTarget));
            assertThat(chains.countDocuments()).isOne();
            // Publishing the first serving ring advances the reserved chain from epoch zero to one.
            assertThat(chains.find().first()).containsEntry("_id", reservedChain.get("_id"))
                    .containsEntry("epoch", 1L);
            String checkpoint = Await.answered("the second reader's durable position",
                    () -> control.durablePosition("second_pipeline", TABLE));
            try (var connection = SharedMySql.connect(mysql); var statement = connection.createStatement()) {
                statement.executeUpdate("INSERT INTO orders VALUES (6, 'six')");
            }
            Await.until("both readers to deliver the CDC row", () -> count(mongo, firstTarget) == SEEDED_ROWS + 1
                    && count(mongo, secondTarget) == SEEDED_ROWS + 1, () -> reading(control, mongo, firstTarget, secondTarget));
            Await.answered("the existing reader's durable position to advance", () -> control
                    .durablePosition("second_pipeline", TABLE).filter(position -> !position.equals(checkpoint)));
            assertThat(chains.countDocuments()).isOne();
            assertThat(chains.find().first()).containsEntry("_id", reservedChain.get("_id"))
                    .containsEntry("epoch", 1L);
        }
    }

    private static boolean waitingForCapture(ControlPlane control) {
        var response = control.sourceRequest("GET", "/api/pipelines/second_pipeline/run-progress", null, null, 200);
        var progress = (Map<?, ?>) JsonReader.parse(response.body());
        var active = (List<?>) progress.get("active");
        return active.stream().anyMatch(activity -> "WAITING_FOR_CAPTURE".equals(((Map<?, ?>) activity).get("stage")));
    }

    private static Map<String, String> workspace(
            Map<String, Object> mysql, String firstTargetUri, String secondTargetUri) {
        Map<String, String> resources = new LinkedHashMap<>();
        resources.put("first_source.tap.yml", source("first_source", mysql));
        resources.put("second_source.tap.yml", source("second_source", mysql));
        resources.put("first_target.tap.yml", target("first_target", firstTargetUri));
        resources.put("second_target.tap.yml", target("second_target", secondTargetUri));
        resources.put("first_pipeline.tap.yml", pipeline("first_pipeline", "first_source", "first_target"));
        resources.put("second_pipeline.tap.yml", pipeline("second_pipeline", "second_source", "second_target"));
        return resources;
    }

    private static String source(String id, Map<String, Object> mysql) {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: mysql
                config: { host: %s, port: %s, database: %s, username: %s, password: %s }
                mode: cdc
                tables: [ orders ]
                """.formatted(id, mysql.get("host"), mysql.get("port"), mysql.get("database"),
                        mysql.get("username"), mysql.get("password"));
    }

    private static String target(String id, String uri) {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: mongodb
                config: { uri: "%s" }
                """.formatted(id, uri);
    }

    private static String pipeline(String id, String source, String target) {
        return """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: %s
                settings: { read_mode: snapshot_and_cdc }
                serve:
                  from: orders
                  sync:
                    - source: %s
                """.formatted(id, source, target);
    }

    private static void seed(Map<String, Object> mysql) throws Exception {
        try (Connection connection = SharedMySql.connect(mysql); Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE orders (id INT PRIMARY KEY, name VARCHAR(64))");
            statement.execute("INSERT INTO orders VALUES "
                    + "(1, 'one'), (2, 'two'), (3, 'three'), (4, 'four'), (5, 'five')");
        }
    }

    private static long count(MongoEndpoints mongo, EndpointAddress target) {
        return mongo.documents(target, TABLE).size();
    }

    private static String reading(
            ControlPlane control,
            MongoEndpoints mongo,
            EndpointAddress firstTarget,
            EndpointAddress secondTarget) {
        return "first target rows=" + count(mongo, firstTarget)
                + ", second target rows=" + count(mongo, secondTarget)
                + ", first state=" + control.state("first_pipeline")
                + ", second state=" + control.state("second_pipeline")
                + ", first logs=" + control.logs("first_pipeline")
                + ", second logs=" + control.logs("second_pipeline");
    }
}
