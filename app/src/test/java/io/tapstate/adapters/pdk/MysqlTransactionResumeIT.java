package io.tapstate.adapters.pdk;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.spi.capture.CaptureConfig;
import io.tapstate.spi.capture.CaptureStart;
import io.tapstate.spi.capture.CaptureStartedListener;
import io.tapstate.spi.capture.SourcePosition;
import io.tapstate.testsupport.ContainerLabels;
import io.tapstate.testsupport.DockerGate;
import java.nio.file.Path;
import java.sql.Driver;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

class MysqlTransactionResumeIT {
    private static final String TABLE = "orders";
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    @Timeout(150)
    void theFirstNewGtidIsDeliveredAfterReopeningFromARowCheckpoint() throws Exception {
        withMysql((port, config, loader, sql, ownedServer) -> verifyReopening(port, config, loader, sql));
    }

    @Test
    @Timeout(150)
    void theUnacknowledgedRowsOfTheOriginalTransactionAreReplayedExactlyOnce() throws Exception {
        withMysql(MysqlTransactionResumeIT::verifyPartialTransaction);
    }

    @FunctionalInterface
    private interface Scenario {
        void run(PdkCapturePort port, CaptureConfig config, ClassLoader loader, Statement sql, boolean ownedServer)
                throws Exception;
    }

    private static void withMysql(Scenario scenario) throws Exception {
        String jar = System.getProperty("tapstate.pdk.it.mysql-jar");
        assumeTrue(jar != null && !jar.isBlank(), "requires a real MySQL connector");
        String mysqlPort = System.getProperty("tapstate.pdk.it.mysql-port");
        if (mysqlPort != null) {
            verify(Path.of(jar), "127.0.0.1", Integer.parseInt(mysqlPort), "", false, scenario);
            return;
        }
        DockerGate.require();
        String password = "resume-fixture-only";
        try (var mysql = new GenericContainer<>(DockerImageName.parse("mysql:8.0"))
                .withEnv("MYSQL_ROOT_PASSWORD", password)
                .withEnv("MYSQL_ROOT_HOST", "%")
                .withExposedPorts(3306)
                .withCommand("--server-id=1097", "--binlog-format=ROW", "--binlog-row-image=FULL",
                        "--gtid-mode=ON", "--enforce-gtid-consistency=ON")
                .waitingFor(Wait.forLogMessage(".*mysqld: ready for connections\\..*port: 3306.*\\n", 1))
                .withStartupTimeout(Duration.ofSeconds(75))) {
            ContainerLabels.configure(mysql);
            mysql.start();
            verify(Path.of(jar), mysql.getHost(), mysql.getMappedPort(3306), password, true, scenario);
        }
    }

    private static void verify(Path jar, String host, int mysqlPort, String password,
            boolean ownedServer, Scenario scenario) throws Exception {
        var classpath = List.of(jar);
        var artifact = new ConnectorIntrospector().introspect(classpath);
        var ref = new ConnectorRef(classpath, artifact.className(), artifact.pdkApiVersion(), null, artifact.spec());
        var port = new PdkCapturePort(id -> ref, new HeapKeyedState());
        String database = "resume_" + UUID.randomUUID().toString().replace("-", "");
        var config = new CaptureConfig("mysql", Map.of(
                "host", host, "port", mysqlPort, "database", database,
                "username", "root", "password", password, "timezone", "+00:00",
                "addtionalString", "useSSL=false&allowPublicKeyRetrieval=true"),
                List.of(TABLE), new PipelineNode("first", "source"));
        try (var loader = ConnectorClassLoader.open(classpath)) {
            Driver driver = (Driver) loader.load("com.mysql.cj.jdbc.Driver").getConstructor().newInstance();
            String url = "jdbc:mysql://" + host + ":" + mysqlPort
                    + "/?sslMode=DISABLED&allowPublicKeyRetrieval=true";
            var credentials = new Properties();
            credentials.setProperty("user", "root");
            credentials.setProperty("password", password);
            try (var connection = driver.connect(url, credentials); var sql = connection.createStatement()) {
                assertThat(query(sql, "SELECT @@gtid_mode")).isEqualTo("ON");
                sql.execute("CREATE DATABASE " + database);
                try {
                    sql.execute("USE " + database);
                    sql.execute("CREATE TABLE orders (id INT PRIMARY KEY, region VARCHAR(20))");
                    sql.execute("INSERT INTO orders VALUES (1, 'before'), (2, 'control')");
                    scenario.run(port, config, loader.load(artifact.className()).getClassLoader(), sql, ownedServer);
                } finally {
                    sql.execute("DROP DATABASE " + database);
                }
            }
        }
    }

    private static void verifyReopening(PdkCapturePort port, CaptureConfig config, ClassLoader loader, Statement sql)
            throws Exception {
        var newReader = config.at(new PipelineNode("second", "source"));
        SourcePosition checkpoint;
        Tail original = new Tail();
        String beforeCheckpoint = query(sql, "SELECT @@global.gtid_executed");
        try (var read = port.cdc(config, CaptureStart.present(), original)) {
            original.awaitStart();
            sql.execute("START TRANSACTION");
            sql.execute("UPDATE orders SET region='checkpoint-prefix' WHERE id=2");
            sql.execute("UPDATE orders SET region='checkpoint' WHERE id=1");
            sql.execute("COMMIT");
            var delivered = original.through("checkpoint");
            assertThat(delivered.regions()).containsExactly("checkpoint-prefix", "checkpoint");
            checkpoint = delivered.position();
        }
        String afterCheckpoint = query(sql, "SELECT @@global.gtid_executed");
        var coordinate = offset(checkpoint, loader).coordinates();
        String checkpointGtid = query(sql, "SELECT GTID_SUBTRACT('" + afterCheckpoint + "', '" + beforeCheckpoint + "')");
        assertThat(checkpointGtid).isNotBlank();
        assertThat(query(sql, "SELECT GTID_SUBSET('" + checkpointGtid + "', '"
                + coordinate.path("gtids").asText() + "')"))
                .as("the checkpoint GTID is already included in the advertised GTID set")
                .isEqualTo("1");
        assertThat(coordinate.path("event").asInt()).as("saved events to skip").isGreaterThan(2);
        assertThat(coordinate.path("row").asInt()).as("saved rows to skip").isEqualTo(1);

        List<Object> snapshot = new ArrayList<>();
        SourcePosition freshSeam;
        try (var rows = port.snapshot(newReader)) {
            freshSeam = rows.seam().orElseThrow();
            rows.forEachRemaining(row -> snapshot.add(row.after().get("region")));
        }
        assertThat(snapshot).containsExactlyInAnyOrder("checkpoint", "checkpoint-prefix");
        sql.execute("START TRANSACTION");
        sql.execute("UPDATE orders SET region='south' WHERE id=1");
        sql.execute("UPDATE orders SET region='west' WHERE id=2");
        sql.execute("COMMIT");
        sql.execute("UPDATE orders SET region='north' WHERE id=2");
        assertThat(query(sql, "SELECT region FROM orders WHERE id=1")).isEqualTo("south");
        assertThat(query(sql, "SELECT region FROM orders WHERE id=2")).isEqualTo("north");

        List<Object> expected = List.of("south", "west", "north");
        assertThat(readThroughControl(port, newReader, freshSeam)).as("fresh snapshot seam").isEqualTo(expected);
        assertThat(Map.of("same reader", readThroughControl(port, config, checkpoint),
                "new reader", readThroughControl(port, newReader, checkpoint)))
                .as("both resumed readers must deliver the first new GTID and the control GTID")
                .isEqualTo(Map.of("same reader", expected, "new reader", expected));
    }

    private static void verifyPartialTransaction(PdkCapturePort port, CaptureConfig config, ClassLoader loader,
            Statement sql, boolean ownedServer) throws Exception {
        // Leave a compressed payload earlier in this binlog. The resumed transaction itself is uncompressed.
        sql.execute("SET SESSION binlog_transaction_compression=ON");
        try {
            sql.execute("INSERT INTO orders VALUES (3, 'compressed-before')");
        } finally {
            sql.execute("SET SESSION binlog_transaction_compression=OFF");
        }
        String before = query(sql, "SELECT @@global.gtid_executed");
        var original = new Tail();
        Delivery prefix;
        try (var read = port.cdc(config, CaptureStart.present(), original)) {
            original.awaitStart();
            String values = IntStream.range(100, 1300).mapToObj(id -> "(" + id + ", 'prefix')")
                    .collect(Collectors.joining(","));
            sql.execute("START TRANSACTION");
            sql.execute("INSERT INTO orders VALUES " + values);
            sql.execute("UPDATE orders SET region='remainder' WHERE id=2");
            sql.execute("COMMIT");
            prefix = original.next();
        }
        assertThat(prefix.events()).hasSizeBetween(1, 1199);
        assertThat(prefix.regions()).containsOnly("prefix");
        var saved = offset(prefix.position(), loader);
        assertThat(saved.coordinates().path("row").asInt()).isPositive();
        String transaction = query(sql, "SELECT GTID_SUBTRACT(@@global.gtid_executed, '" + before + "')");
        assertThat(query(sql, "SELECT GTID_SUBSET('" + transaction + "', '"
                + saved.coordinates().path("gtids").asText() + "')")).isEqualTo("1");
        sql.execute("UPDATE orders SET region='first-new' WHERE id=1");
        sql.execute("UPDATE orders SET region='north' WHERE id=1");

        assertRemainingRows(port, config, prefix.position(), prefix);

        var legacy = offset(prefix.position(), loader);
        legacy.coordinates().remove("server_id");
        legacy.coordinates().remove("transaction_id");
        assertRefused(port, config, legacy.token());
        legacy.coordinates().put("transaction_id", transaction);
        assertRemainingRows(port, config, legacy.token(), prefix);

        // A valid GTID checkpoint excludes its in-flight transaction and can use auto-positioning.
        var gtidReplay = offset(prefix.position(), loader);
        gtidReplay.coordinates().put("gtids", before);
        assertRemainingRows(port, config, gtidReplay.token(), prefix);

        var foreign = offset(prefix.position(), loader);
        foreign.coordinates().put("server_id", saved.coordinates().path("server_id").asLong() + 1);
        assertRefused(port, config, foreign.token());

        if (ownedServer) {
            purgeCheckpointLog(sql, saved);
            assertRefused(port, config, prefix.position());
        }
        assertThat(offset(prefix.position(), loader).coordinates()).isEqualTo(saved.coordinates());
    }

    private static void purgeCheckpointLog(Statement sql, Offset saved) throws SQLException {
        sql.execute("FLUSH BINARY LOGS");
        var currentLog = query(sql, "SHOW MASTER STATUS");
        assertThat(currentLog).isNotEqualTo(saved.coordinates().path("file").asText());
        assertThat(currentLog).matches("[a-zA-Z0-9_.-]+[.][0-9]+");
        sql.execute("PURGE BINARY LOGS TO '" + currentLog + "'");
    }

    private static void assertRefused(PdkCapturePort port, CaptureConfig config, SourcePosition position)
            throws InterruptedException {
        var tail = new Tail();
        try (var read = port.cdc(config, CaptureStart.resume(position), tail)) {
            assertThat(tail.deliveries.poll(15, TimeUnit.SECONDS))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(ConnectorError.POSITION_UNREADABLE));
            assertThat(tail.started.getCount()).isOne();
        }
    }

    private static void assertRemainingRows(PdkCapturePort port, CaptureConfig config, SourcePosition position,
            Delivery prefix) throws InterruptedException {
        var tail = new Tail();
        try (var read = port.cdc(config, CaptureStart.resume(position), tail)) {
            var replayed = tail.through("north");
            var inserts = new ArrayList<>(prefix.events());
            inserts.addAll(replayed.events().stream().filter(row -> "prefix".equals(row.after().get("region"))).toList());
            assertThat(inserts).extracting(row -> ConvertedValue.unwrap(row.after().get("id")))
                    .containsExactlyElementsOf(IntStream.range(100, 1300).asLongStream().boxed().toList());
            assertThat(replayed.regions().stream().filter(region -> !"prefix".equals(region)).toList())
                    .containsExactly("remainder", "first-new", "north");
        }
    }

    private record Offset(Object original, ObjectNode document, String partition, ObjectNode coordinates) {
        SourcePosition token() {
            ((ObjectNode) document.path("offset")).put(partition, coordinates.toString());
            Object copy = PdkJsonProvider.parser().fromJson(document.toString(), original.getClass());
            return new SourcePosition(ConnectorOffsetCodec.toToken("mysql", copy));
        }
    }

    private static Offset offset(SourcePosition position, ClassLoader loader) throws Exception {
        Object original = ConnectorOffsetCodec.fromToken("mysql", position.token(), loader);
        var doc = (ObjectNode) JSON.readTree(PdkJsonProvider.parser().toJson(original));
        JsonNode positions = doc.path("offset");
        assertThat(positions.size()).isEqualTo(1);
        var partition = positions.fields().next();
        return new Offset(original, doc, partition.getKey(), (ObjectNode) JSON.readTree(partition.getValue().asText()));
    }

    private static String query(Statement sql, String statement) throws SQLException {
        try (var result = sql.executeQuery(statement)) {
            assertThat(result.next()).isTrue();
            return result.getString(1);
        }
    }

    private static List<Object> readThroughControl(PdkCapturePort port, CaptureConfig config, SourcePosition checkpoint)
            throws InterruptedException {
        var tail = new Tail();
        try (var read = port.cdc(config, CaptureStart.resume(checkpoint), tail)) {
            return tail.through("north").regions();
        }
    }

    private record Delivery(List<Envelope> events, SourcePosition position) {
        List<Object> regions() {
            return events.stream().map(row -> row.after().get("region")).toList();
        }
    }

    private static final class Tail implements CaptureStartedListener {
        private final CountDownLatch started = new CountDownLatch(1);
        private final LinkedBlockingQueue<Object> deliveries = new LinkedBlockingQueue<>();

        @Override
        public void onStart(SourcePosition position) {
            started.countDown();
        }

        @Override
        public void onBatch(List<Envelope> events, Optional<SourcePosition> position) {
            if (!events.isEmpty()) {
                deliveries.add(new Delivery(events, position.orElseThrow()));
            }
        }

        @Override
        public void onError(Throwable error) {
            deliveries.add(error);
        }

        void awaitStart() throws InterruptedException {
            assertThat(started.await(15, TimeUnit.SECONDS)).as("capture sampled its starting offset").isTrue();
        }

        Delivery through(String region) throws InterruptedException {
            var changes = new ArrayList<Envelope>();
            Delivery delivery;
            do {
                delivery = next();
                changes.addAll(delivery.events());
            } while (!delivery.regions().contains(region));
            return new Delivery(changes, delivery.position());
        }

        Delivery next() throws InterruptedException {
            Object result = deliveries.poll(15, TimeUnit.SECONDS);
            if (result instanceof Throwable failure) {
                throw new AssertionError("MySQL capture failed", failure);
            }
            assertThat(result).as("a positioned CDC row delivery").isInstanceOf(Delivery.class);
            return (Delivery) result;
        }
    }
}
