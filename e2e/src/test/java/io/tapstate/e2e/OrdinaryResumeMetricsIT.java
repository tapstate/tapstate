package io.tapstate.e2e;

import com.hazelcast.core.Hazelcast;
import com.hazelcast.jet.Job;
import com.hazelcast.jet.core.JobStatus;
import com.hazelcast.jet.core.metrics.MetricTags;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.testsupport.DockerGate;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.SoftAssertions.assertSoftly;

class OrdinaryResumeMetricsIT {
    private static final String PIPELINE = "ordinary_resume_metrics";
    private static final String SOURCE = "resume_source";
    private static final String TARGET = "resume_target";
    private static final String TABLE = "orders";
    private static final long SNAPSHOT_ROWS = 12;
    private static final Duration WAIT = Duration.ofSeconds(90);

    @Test
    void recordsOutRetainsSettledWritesAndStartAfterOrdinaryResume() throws SQLException {
        DockerGate.require();
        RealConnectorGate.require("mysql", "mongodb");
        var mysql = SharedMySql.settings(PIPELINE);
        execute(mysql, "CREATE TABLE orders (id INT PRIMARY KEY, amount INT NOT NULL)", """
                INSERT INTO orders VALUES (1, 10), (2, 10), (3, 10), (4, 10), (5, 10), (6, 10),
                    (7, 10), (8, 10), (9, 10), (10, 10), (11, 10), (12, 10)
                """);
        String targetUri = SharedMongo.replicaSetUrl(PIPELINE + "_target");
        var target = EndpointAddress.uri(targetUri);

        try (var storage = PreparedNativeStore.create(); var server = Tiers.REAL_PROCESS.launch(storage);
                var mongo = new MongoEndpoints()) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector("mysql", ConnectorJars.bytesFor("mysql"));
            control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
            apply(control, mysql, targetUri);
            control.lifecycle(PIPELINE, LifecycleVerb.START);

            Await.until("the initial snapshot to reach MongoDB", WAIT, () -> mongo.count(target, TABLE) == SNAPSHOT_ROWS,
                    () -> "target rows=" + mongo.count(target, TABLE) + ", state=" + control.state(PIPELINE));
            execute(mysql, "UPDATE orders SET amount=20 WHERE id=1");
            awaitAmount(mongo, target, 20);
            var before = Await.answered("the output counter to include the initial snapshot and CDC write", WAIT,
                    () -> output(control).filter(reading -> reading.records() >= SNAPSHOT_ROWS + 1));
            var scope = scope(storage);
            long generation = Await.answered("the authoritative execution generation", WAIT,
                    () -> control.executionGenerationOf(PIPELINE));

            control.lifecycle(PIPELINE, LifecycleVerb.PAUSE);
            awaitState(control, PipelineState.PAUSED);
            control.lifecycle(PIPELINE, LifecycleVerb.RESUME);
            awaitState(control, PipelineState.RUNNING);
            execute(mysql, "UPDATE orders SET amount=30 WHERE id=1");
            awaitAmount(mongo, target, 30);
            Instant confirmedAt = Instant.now();

            var first = awaitFreshOutput(control, before, confirmedAt);
            var after = awaitFreshOutput(control, before, first.observedAt());
            assertThat(scope(storage)).as("pipeline incarnation").isEqualTo(scope);
            assertThat(control.executionGenerationOf(PIPELINE)).as("authoritative execution generation")
                    .contains(generation);
            assertThat(control.state(PIPELINE)).contains(PipelineState.RUNNING);
            System.out.printf("Ordinary resume: generation=%d, target amount=30, before=%s, after=%s%n",
                    generation, before, after);
            assertSoftly(softly -> {
                softly.assertThat(after.records()).as("records.out after a confirmed CDC write in the same execution")
                        .isGreaterThanOrEqualTo(before.records() + 1);
                softly.assertThat(after.starts()).as("public accumulation start of outbound records")
                        .isEqualTo(before.starts());
            });
        }
    }

    @Test
    void repeatedOrdinaryResumesMatchTheTargetLedgerAndAnIndependentRestartResetsIt(@TempDir Path directory)
            throws IOException {
        DockerGate.require();
        var source = Files.createDirectory(directory.resolve("source"));
        var target = Files.createDirectory(directory.resolve("target"));
        var sourceAddress = EndpointAddress.uri(source.toString());
        var targetAddress = EndpointAddress.uri(target.toString());
        var writes = new WriteWitness(directory.resolve("writes"));
        var existingMembers = Hazelcast.getAllHazelcastInstances();
        try (var storage = PreparedNativeStore.create(); var server = InProcessServer.startPrepared(storage);
                var files = new FileEndpoints()) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID, Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
            files.seed(sourceAddress, TABLE, SeedRows.generated(3));
            control.apply(Map.of(
                    "source.tap.yml", Workspaces.cdcSourceYaml(SOURCE, source, List.of(TABLE),
                            Map.of("start_after_existing_rows", "true")),
                    "target.tap.yml", Workspaces.targetYaml(TARGET, target,
                            Map.of("write_witness", writes.directory().toString())),
                    "pipeline.tap.yml", Workspaces.pipelineYaml(PIPELINE, SOURCE, TARGET, List.of(TABLE))));
            control.discoverSchema(SOURCE, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            Await.until("the snapshot to be confirmed before ordinary resume", WAIT,
                    () -> control.snapshotTables(PIPELINE).containsKey(TABLE)
                            && control.snapshotTables(PIPELINE).get(TABLE).landed(),
                    () -> "snapshot=" + control.snapshotTables(PIPELINE));
            var first = awaitLedger(control, writes, 0, 0, null);
            var readSeries = outboundSeries("read");
            var insertSeries = outboundSeries("insert");
            assertThat(first.series()).as("outbound series before any CDC writes").containsOnlyKeys(readSeries);
            var snapshot = first.series().get(readSeries);
            assertThat(snapshot.records()).as("confirmed snapshot writes").isEqualTo(3L);

            var member = Hazelcast.getAllHazelcastInstances().stream()
                    .filter(candidate -> !existingMembers.contains(candidate) && candidate.getJet().getJob(PIPELINE) != null)
                    .findFirst().orElseThrow();
            var job = member.getJet().getJob(PIPELINE);
            long generation = control.executionGenerationOf(PIPELINE).orElseThrow();
            var reading = first;
            Instant insertStart = null;
            for (int round = 1; round <= 2; round++) {
                long before = writes.rows().size();
                control.lifecycle(PIPELINE, LifecycleVerb.PAUSE);
                Await.until("the original Jet Job to be suspended", WAIT,
                        () -> job.getStatus() == JobStatus.SUSPENDED
                                && control.state(PIPELINE).filter(PipelineState.PAUSED::equals).isPresent(),
                        () -> "Job=" + job.getStatus() + ", state=" + control.state(PIPELINE));
                control.lifecycle(PIPELINE, LifecycleVerb.RESUME);
                awaitState(control, PipelineState.RUNNING);
                files.cdc(sourceAddress, TABLE, CdcOp.INSERT, 1);
                reading = awaitLedger(control, writes, before, 0, reading.observedAt());
                System.out.printf("Ordinary resume round %d: target ledger=%d, observation=%s%n",
                        round, writes.rows().size(), reading);
                assertThat(reading.series()).containsOnlyKeys(readSeries, insertSeries)
                        .containsEntry(readSeries, snapshot);
                var inserts = reading.series().get(insertSeries);
                assertThat(inserts.records()).as("confirmed CDC inserts after resume %d", round).isEqualTo(round);
                if (round == 1) {
                    insertStart = inserts.start();
                    assertThat(insertStart).as("start of the first CDC insert series").isAfter(snapshot.start());
                } else {
                    assertThat(inserts.start()).as("CDC insert series start after the second resume")
                            .isEqualTo(insertStart);
                }
                assertThat(control.executionGenerationOf(PIPELINE)).contains(generation);
            }

            String previous = Await.answered("the current native output window", WAIT, () -> nativeOutputWindow(job));
            long beforeRestart = writes.rows().size();
            var previousReading = reading;
            job.restart();
            Await.answered("a fresh physical execution on the same Job", WAIT,
                    () -> nativeOutputWindow(job).filter(window -> !window.equals(previous)));
            files.cdc(sourceAddress, TABLE, CdcOp.INSERT, 1);
            var restarted = awaitLedger(control, writes, beforeRestart, beforeRestart, previousReading.observedAt());
            assertThat(restarted.series()).containsOnlyKeys(insertSeries);
            assertThat(restarted.series().get(insertSeries).records()).isEqualTo(1L);
            assertThat(restarted.starts()).doesNotContainAnyElementsOf(previousReading.starts());
            assertThat(control.executionGenerationOf(PIPELINE)).contains(generation);
            assertThat(files.count(targetAddress, TABLE)).isEqualTo(6L);
        }
    }

    private static Map<String, String> outboundSeries(String operation) {
        return Map.of("direction", "out", "op", operation, "tapstate.pipeline.id", PIPELINE,
                "tapstate.table.id", TABLE);
    }

    private static Optional<String> nativeOutputWindow(Job job) {
        var ids = job.getMetrics().get("outCountingSince").stream().map(point -> point.tag(MetricTags.EXECUTION))
                .distinct().toList();
        return ids.size() == 1 ? Optional.ofNullable(ids.getFirst()) : Optional.empty();
    }

    private static Output awaitLedger(ControlPlane control, WriteWitness writes, long previousWrites,
            long excludedWrites, Instant previousSample) {
        return Await.answered("the output to match acknowledged deliveries", WAIT, () -> {
            long delivered = writes.rows().size();
            return output(control).filter(reading -> delivered > previousWrites
                    && reading.records() == delivered - excludedWrites
                    && (previousSample == null || reading.observedAt().isAfter(previousSample)));
        });
    }

    private static Output awaitFreshOutput(ControlPlane control, Output before, Instant after) {
        return Await.answered("fresh output reflecting resumed delivery", WAIT, () -> output(control)
                .filter(reading -> reading.observedAt().isAfter(after))
                .filter(reading -> reading.records() > 0
                        && (reading.records() > before.records() || !reading.starts().equals(before.starts()))));
    }

    private static Optional<Output> output(ControlPlane control) {
        var points = control.metricFacts(PIPELINE).stream()
                .filter(fact -> "tapstate.pipeline.records".equals(fact.get("name")))
                .flatMap(fact -> ((List<?>) fact.get("points")).stream())
                .map(point -> (Map<?, ?>) point)
                .filter(point -> "out".equals(((Map<?, ?>) point.get("attributes")).get("direction")))
                .toList();
        if (points.isEmpty()) return Optional.empty();
        Map<Map<?, ?>, Counter> series = points.stream().collect(Collectors.toUnmodifiableMap(
                point -> Map.copyOf((Map<?, ?>) point.get("attributes")),
                point -> new Counter(((Number) point.get("value")).longValue(),
                        Instant.parse((String) point.get("startTime")))));
        var observedAt = points.stream().map(point -> Instant.parse((String) point.get("observedAt")))
                .max(Instant::compareTo).orElseThrow();
        return Optional.of(new Output(series, observedAt));
    }

    private record Counter(long records, Instant start) {}

    private record Output(Map<Map<?, ?>, Counter> series, Instant observedAt) {
        long records() {
            return series.values().stream().mapToLong(Counter::records).sum();
        }

        Set<Instant> starts() {
            return series.values().stream().map(Counter::start).collect(Collectors.toUnmodifiableSet());
        }
    }

    private static PipelineIntentScope scope(PreparedNativeStore storage) {
        try (var configuration = MongoConfigurationDomain.openExisting(
                new MongoConnectionSettings(storage.configurationUri(), null, Duration.ofSeconds(5)))) {
            return configuration.intents().load(PIPELINE).orElseThrow().scope();
        }
    }

    private static void awaitAmount(MongoEndpoints mongo, EndpointAddress target, int amount) {
        Await.until("order 1 to reach amount " + amount + " in MongoDB", WAIT,
                () -> mongo.documents(target, TABLE).stream().anyMatch(row -> row.get("id") instanceof Number id
                        && id.intValue() == 1 && row.get("amount") instanceof Number value && value.intValue() == amount),
                () -> "target rows=" + mongo.documents(target, TABLE));
    }

    private static void awaitState(ControlPlane control, PipelineState state) {
        Await.until("pipeline to reach " + state, WAIT,
                () -> control.state(PIPELINE).filter(state::equals).isPresent(),
                () -> "state=" + control.state(PIPELINE) + ", logs=" + control.logs(PIPELINE));
    }

    private static void execute(Map<String, Object> mysql, String... commands) throws SQLException {
        try (var connection = SharedMySql.connect(mysql); var statement = connection.createStatement()) {
            for (String command : commands) statement.executeUpdate(command);
        }
    }

    private static void apply(ControlPlane control, Map<String, Object> mysql, String targetUri) {
        control.apply(Map.of(
                "source.tap.yml", """
                        version: tapstate/v1
                        kind: source
                        id: %s
                        connector: mysql
                        config: { host: %s, port: %s, database: %s, username: %s, password: %s }
                        mode: cdc
                        tables: [ %s ]
                        """.formatted(SOURCE, mysql.get("host"), mysql.get("port"), mysql.get("database"),
                                mysql.get("username"), mysql.get("password"), TABLE),
                "target.tap.yml", """
                        version: tapstate/v1
                        kind: source
                        id: %s
                        connector: mongodb
                        config: { uri: "%s" }
                        """.formatted(TARGET, targetUri),
                "pipeline.tap.yml", """
                        version: tapstate/v1
                        kind: pipeline
                        id: %s
                        source: %s
                        settings: { read_mode: snapshot_and_cdc }
                        serve:
                          from: %s
                          sync:
                            - source: %s
                        """.formatted(PIPELINE, SOURCE, TABLE, TARGET)));
        control.discoverSchema(SOURCE, "mysql", mysql);
    }
}
