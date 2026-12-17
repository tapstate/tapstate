package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.spi.store.PipelineStateMapping;
import io.tapstate.testsupport.ContainerLabels;
import io.tapstate.testsupport.DockerGate;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.utility.DockerImageName;

/** Uses the real CLI and sink to distinguish delivered CDC from another snapshot of the source. */
class MysqlGtidRecoveryIT {
    private static final String FIRST = "mysql_gtid_first";
    private static final String SECOND = "mysql_gtid_second";

    @Test
    void restartRerunAndASecondPipelineDeliverTheFirstTransactions(@TempDir Path cliHome) throws Exception {
        RealConnectorGate.require("mysql", "mongodb");
        String mysqlPort = System.getProperty("tapstate.e2e.mysql-gtid-port");
        String mongoPort = System.getProperty("tapstate.e2e.mysql-gtid-mongo-port");
        if (mysqlPort != null && mongoPort != null) {
            verify("127.0.0.1", Integer.parseInt(mysqlPort), "root", "",
                    db -> "mongodb://127.0.0.1:" + mongoPort + "/" + db + "?replicaSet=probe", cliHome);
            return;
        }
        DockerGate.require();
        try (var mysql = new MySQLContainer<>(DockerImageName.parse("mysql:8.0"))
                .withPassword("mysql-gtid-fixture")
                .withEnv("MYSQL_ROOT_HOST", "%")
                .withCommand("--server-id=1097", "--gtid-mode=ON", "--enforce-gtid-consistency=ON",
                        "--binlog-format=ROW", "--binlog-row-image=FULL")
                .withStartupTimeout(Duration.ofSeconds(75))) {
            ContainerLabels.configure(mysql);
            mysql.start();
            verify(mysql.getHost(), mysql.getMappedPort(3306), "root", mysql.getPassword(),
                    SharedMongo::replicaSetUrl, cliHome);
        }
    }

    private static void verify(String host, int port, String username, String password,
            Function<String, String> mongoUri, Path cliHome) throws Exception {
        String database = "gtid_" + UUID.randomUUID().toString().replace("-", "");
        String url = "jdbc:mysql://" + host + ":" + port + "/?sslMode=DISABLED&allowPublicKeyRetrieval=true";
        try (var connection = DriverManager.getConnection(url, username, password);
                var sql = connection.createStatement()) {
            sql.execute("CREATE DATABASE " + database);
            try {
                sql.execute("USE " + database);
                sql.execute("CREATE TABLE orders (id INT PRIMARY KEY, region VARCHAR(32))");
                sql.execute("INSERT INTO orders VALUES (1, 'seed'), (2, 'delete-me'), (3, 'control')");
                verifyDelivery(host, port, username, password, mongoUri, cliHome, sql, database);
            } finally {
                sql.execute("DROP DATABASE " + database);
            }
        }
    }

    private static void verifyDelivery(String host, int port, String username, String password,
            Function<String, String> mongoUri, Path cliHome, Statement sql, String database) throws Exception {
        String targetUri = mongoUri.apply(database);
        try (var targetClient = MongoClients.create(targetUri);
                AutoCloseable targetCleanup = () -> targetClient.getDatabase(database).drop();
                var storage = PreparedNativeStore.createOn(mongoUri).retainingConnectorDirectory();
                var mongo = new MongoEndpoints()) {
            String source = """
                    version: tapstate/v1
                    kind: source
                    id: gtid_source
                    connector: mysql
                    config:
                      host: "%s"
                      port: %s
                      database: %s
                      username: "%s"
                      password: "%s"
                    mode: cdc
                    tables: [orders]
                    """.formatted(host, port, database, username, password);
            String sink = """
                    version: tapstate/v1
                    kind: source
                    id: gtid_target
                    connector: mongodb
                    config: {uri: "%s"}
                    """.formatted(targetUri);
            var target = EndpointAddress.uri(targetUri);
            try (var server = Tiers.IN_PROCESS.launch(storage, storage.connectorDirectory())) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                control.registerConnector("mysql", ConnectorJars.bytesFor("mysql"));
                control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                control.apply(Map.of("gtid_source.tap.yml", source, "gtid_target.tap.yml", sink,
                        FIRST + ".tap.yml", pipeline(FIRST)));
                control.discoverSchema("gtid_source", "mysql",
                        Map.of("host", host, "port", port, "database", database, "username", username, "password", password));
                control.lifecycle(FIRST, LifecycleVerb.START);
                awaitSnapshot(control, FIRST, null);
                sql.execute("START TRANSACTION");
                sql.execute("UPDATE orders SET region='checkpoint-a' WHERE id=3");
                sql.execute("UPDATE orders SET region='checkpoint-b' WHERE id=1");
                sql.execute("COMMIT");
                awaitRows(control, FIRST, mongo, target, "checkpoint-b", "delete-me", "checkpoint-a");
                Await.answered("the first run's durable CDC position",
                        () -> control.ackedChangeSeq(FIRST).filter(count -> count > 0));
            }

            // A service replacement must reopen the physical reader from its persisted source position.
            sql.execute("UPDATE orders SET region='while-stopped' WHERE id=1");
            sql.execute("DELETE FROM orders WHERE id=2");
            sql.execute("UPDATE orders SET region='resumed-control' WHERE id=3");
            verifyRestartedServer(storage, mongo, target, cliHome, sql, source, sink);
        }
    }

    private static void verifyRestartedServer(PreparedNativeStore storage, MongoEndpoints mongo, EndpointAddress target,
            Path cliHome, Statement sql, String source, String sink) throws Exception {
        try (var server = Tiers.IN_PROCESS.launch(storage, storage.connectorDirectory())) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            awaitRows(control, FIRST, mongo, target, "while-stopped", "resumed-control");
            control.lifecycle(FIRST, LifecycleVerb.PAUSE);
            Await.until("the pipeline is paused before CLI restart",
                    () -> control.state(FIRST).filter(PipelineState.PAUSED::equals).isPresent(),
                    () -> control.logs(FIRST));
            restart(server, cliHome, FIRST, false);
            Await.until("the resumed pipeline is running",
                    () -> control.state(FIRST).filter(PipelineState.RUNNING::equals).isPresent(),
                    () -> control.logs(FIRST));
            sql.execute("UPDATE orders SET region='after-restart' WHERE id=1");
            awaitRows(control, FIRST, mongo, target, "after-restart", "resumed-control");

            String beforeRerun = awaitSnapshot(control, FIRST, null);
            restart(server, cliHome, FIRST, true);
            awaitSnapshot(control, FIRST, beforeRerun);
            assertUpdateAndDelete(control, FIRST, sql, mongo, target, "after-rerun");

            String firstArtifact = control.contentHash(FIRST);
            String savedSource = control.contentHash("gtid_source");
            stopAndDelete(storage, control, firstArtifact);
            assertThat(control.artifact(FIRST)).isEmpty();
            control.apply(Map.of("gtid_source.tap.yml", source, "gtid_target.tap.yml", sink,
                    SECOND + ".tap.yml", pipeline(SECOND)));
            assertThat(control.contentHash("gtid_source")).isEqualTo(savedSource);
            control.startAnswering(SECOND, "target-not-empty", "keep");
            awaitSnapshot(control, SECOND, null);
            assertUpdateAndDelete(control, SECOND, sql, mongo, target, "after-reuse");
        }
    }

    private static void stopAndDelete(PreparedNativeStore storage, ControlPlane control, String artifact) {
        Duration budget = Duration.ofSeconds(5);
        try (var configuration = MongoConfigurationDomain.openExisting(
                new MongoConnectionSettings(storage.configurationUri(), null, budget))) {
            long generation = configuration.pipelineState(FIRST, budget).orElseThrow().stateGeneration();
            control.stop(FIRST, true);
            Await.until("the clearing stop published its successor generation",
                    () -> control.state(FIRST).filter(PipelineState.STOPPED::equals).isPresent()
                            && configuration.pipelineState(FIRST, budget).filter(mapping ->
                                    mapping.phase() == PipelineStateMapping.Phase.ACTIVE
                                            && mapping.stateGeneration() > generation).isPresent(),
                    () -> "mapping=" + configuration.pipelineState(FIRST, budget) + ", logs=" + control.logs(FIRST));
            PipelineLogLifetimeIT.deleteAtRest(control, FIRST, artifact);
        }
    }

    private static void assertUpdateAndDelete(ControlPlane control, String pipeline, Statement sql,
            MongoEndpoints mongo, EndpointAddress target, String value) throws Exception {
        long previous = control.ackedChangeSeq(pipeline).orElse(0L);
        sql.execute("UPDATE orders SET region='" + value + "' WHERE id=1");
        awaitRows(control, pipeline, mongo, target, value, "resumed-control");
        long first = Await.answered("the first transaction was acknowledged",
                () -> control.ackedChangeSeq(pipeline).filter(count -> count > previous));
        sql.execute("DELETE FROM orders WHERE id=3");
        awaitRows(control, pipeline, mongo, target, value);
        Await.answered("the second transaction was acknowledged",
                () -> control.ackedChangeSeq(pipeline).filter(count -> count > first));
        sql.execute("INSERT INTO orders VALUES (3, 'resumed-control')");
        awaitRows(control, pipeline, mongo, target, value, "resumed-control");
    }

    private static String awaitSnapshot(ControlPlane control, String pipeline, String original) {
        return (String) Await.answered("the completed snapshot of " + pipeline, () -> control.initialLoad(pipeline)
                .filter(load -> "STREAMING".equals(load.get("phase"))
                        && load.get("runKey") instanceof String key && !key.equals(original))).get("runKey");
    }

    private static void awaitRows(ControlPlane control, String pipeline, MongoEndpoints mongo,
            EndpointAddress target, String... expected) {
        List<String> regions = java.util.Arrays.stream(expected).sorted().toList();
        Await.until("MongoDB regions " + regions,
                () -> regions(mongo, target).equals(regions),
                () -> "target=" + regions(mongo, target) + ", logs=" + control.logs(pipeline));
    }

    private static List<String> regions(MongoEndpoints mongo, EndpointAddress target) {
        return mongo.documents(target, "orders").stream().map(row -> String.valueOf(row.get("region"))).sorted().toList();
    }

    private static void restart(ServerHandle server, Path home, String pipeline, boolean rerun) {
        var arguments = new ArrayList<>(List.of("-c", server.baseUrl().toString(), "-u", "e2e", "restart", pipeline, "-y"));
        if (rerun) arguments.add("--rerun");
        var result = CliOnce.runWithPassword("e2e-password", List.of("-Duser.home=" + home),
                arguments.toArray(String[]::new));
        assertThat(result.exitCode()).as("%s%n%s", result.stdout(), result.stderr()).isZero();
    }

    private static String pipeline(String id) {
        return """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: gtid_source
                settings: {read_mode: snapshot_and_cdc}
                serve:
                  from: orders
                  sync:
                    - source: gtid_target
                """.formatted(id);
    }
}
