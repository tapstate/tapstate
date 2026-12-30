package io.tapstate.e2e;

import io.tapstate.core.event.RowValueError;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.testsupport.DockerGate;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Connector rows with colliding Integer/String map keys fail through the real HTTP status surface.
 * The declarative seed vocabulary cannot represent these distinct Java keys, so the harness connector
 * supplies them before the host's normal PDK conversion and snapshot handoff. Ordinary rows still cross.
 */
class AMixedMapKeyRowFailsBeforeDeliveryIT {

    private static final String PIPELINE = "map_keys";

    @BeforeAll
    static void requireDocker() {
        DockerGate.require();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aMixedKeyRowFailsWithItsDiagnosticWhileAnOrdinaryRowIsDelivered(
            boolean mixedKeys, @TempDir Path directory) throws Exception {
        Path source = Files.createDirectory(directory.resolve("source"));
        Path target = Files.createDirectory(directory.resolve("target"));
        Files.writeString(source.resolve("orders.csv"), "id,seq,dict\n1,1,ordinary\n");
        Path written = target.resolve("orders.csv");
        Path jar = E2eConnectorJar.buildInto(directory);
        try (PreparedNativeStore storage = PreparedNativeStore.create();
                ServerHandle server = InProcessServer.startPrepared(storage)) {
            ControlPlane control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID, Files.readAllBytes(jar));
            Map<String, Object> config = Map.of("uri", source.toString(), "mixed_map_keys", mixedKeys);
            control.discoverSchema("src_orders", E2eConnectorJar.CONNECTOR_ID, config);
            apply(control, source, target, "mixed_map_keys: " + mixedKeys, true, "snapshot_only");
            control.lifecycle(PIPELINE, LifecycleVerb.START);

            if (mixedKeys) {
                ControlPlane.Failure failure = Await.answered("the invalid row's published failure",
                        () -> control.failure(PIPELINE));
                assertThat(failure.code()).isEqualTo(RowValueError.NON_STRING_MAP_KEY.code());
                assertThat(failure.params()).containsEntry("path", "$/after/dict")
                        .containsEntry("keyType", "java.lang.Integer");
                assertThat(control.state(PIPELINE)).contains(PipelineState.FAILED);
                assertThat(written).doesNotExist();
            } else {
                Await.until("the ordinary row to reach its target", () -> Files.exists(written),
                        () -> "state=" + control.state(PIPELINE) + ", failure=" + control.failure(PIPELINE));
                assertThat(Files.readAllLines(written)).containsExactly("id,seq,dict", "1,1,ordinary");
                assertThat(control.failure(PIPELINE)).isEmpty();
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "false,true", "true,true"})
    void refusesAnInexactIntegerBeforeDelivery(boolean shared, boolean duringCdc, @TempDir Path dir) throws Exception {
        refuseInexact(shared, duringCdc, dir, "integer_field", java.math.BigInteger.TEN.pow(38).toString(),
                java.math.BigInteger.TEN.pow(34).add(java.math.BigInteger.ONE).toString(), RowValueError.INTEGER_NOT_EXACT);
    }

    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "false,true", "true,true"})
    void refusesAnInexactDecimalBeforeDelivery(boolean shared, boolean duringCdc, @TempDir Path dir) throws Exception {
        refuseInexact(shared, duringCdc, dir, "decimal_field", "12345678901234567890.12345678901234",
                "12345678901234567890.123456789012345", RowValueError.DECIMAL_NOT_EXACT);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void sharedLogRefusesOutOfRangeLocalClocksBeforeDelivery(boolean upper, @TempDir Path dir) throws Exception {
        // The snapshot goes straight to the writer. Only retained changes require a BSON date.
        var lowerLimit = java.time.LocalDateTime.MIN.toString();
        var upperLimit = java.time.LocalDateTime.MAX.toString();
        refuseInexact(true, true, dir, "local_time_field", upper ? lowerLimit : upperLimit,
                upper ? upperLimit : lowerLimit,
                RowValueError.LOCAL_DATE_OUT_OF_RANGE);
    }

    @org.junit.jupiter.api.Test
    void pendingCheckpointCannotReplaceARejectedClock(@TempDir Path dir) throws Exception {
        var source = Files.createDirectory(dir.resolve("source"));
        var target = Files.createDirectory(dir.resolve("target"));
        var input = source.resolve("orders.csv");
        var output = target.resolve("orders.csv");
        var hold = Files.createFile(dir.resolve("tail-failure"));
        String clock = "2026-01-01T01:02:03";
        Files.writeString(input, "id,seq,dict\n1,1," + clock + "\n");
        try (var storage = PreparedNativeStore.create(); var server = InProcessServer.startPrepared(storage)) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID, Files.readAllBytes(E2eConnectorJar.buildInto(dir)));
            control.discoverSchema("src_orders", E2eConnectorJar.CONNECTOR_ID,
                    Map.of("uri", source.toString(), "local_time_field", "dict", "resume_offsets", true, "hold", dir.toString()));
            apply(control, source, target, "local_time_field: dict, resume_offsets: true, hold: \"" + dir + "\"",
                    true, "snapshot_and_cdc");
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            Await.until("the initial snapshot", () -> Files.exists(output) && !control.snapshotTables(PIPELINE).isEmpty()
                            && control.snapshotTables(PIPELINE).values().stream().allMatch(table -> table.landed()),
                    () -> "failure=" + control.failure(PIPELINE));
            Files.writeString(input, "2,2," + clock + "\n", java.nio.file.StandardOpenOption.APPEND);
            Await.until("the valid CDC row", () -> control.ackedChangeSeq(PIPELINE).isPresent(),
                    () -> "failure=" + control.failure(PIPELINE));
            // A durable position can already have been flushed. Deliver another batch
            // and leave its checkpoint to the scheduler while the source reports the refusal.
            var confirmed = control.ackedChangeSeq(PIPELINE).orElseThrow();
            Files.writeString(input, "3,3," + clock + "\n", java.nio.file.StandardOpenOption.APPEND);
            Await.until("the next valid target row", () -> {
                try {
                    return Files.readAllLines(output).contains("3,3," + clock);
                } catch (java.io.IOException failure) {
                    throw new java.io.UncheckedIOException(failure);
                }
            }, () -> "failure=" + control.failure(PIPELINE));
            var invalid = java.time.LocalDateTime.MAX.toString();
            Files.writeString(input, "4,4," + invalid + "\n", java.nio.file.StandardOpenOption.APPEND);
            try {
                Await.until("the delayed source error", () -> Files.exists(dir.resolve("held-tail-failure")),
                        () -> "failure=" + control.failure(PIPELINE));
                var failure = Await.answered("the first CDC refusal", () -> control.failure(PIPELINE));
                assertThat(failure.code()).isEqualTo(RowValueError.LOCAL_DATE_OUT_OF_RANGE.code());
                assertThat(failure.params()).containsOnly(Map.entry("targetType", "BSON Date"));
                assertThat(failure.toString()).doesNotContain(invalid);
                assertThat(control.state(PIPELINE)).contains(PipelineState.FAILED);
                assertThat(control.ackedChangeSeq(PIPELINE).orElseThrow()).isBetween(confirmed, confirmed + 1);
                assertThat(Files.readAllLines(output)).containsExactly(
                        "id,seq,dict", "1,1," + clock, "2,2," + clock, "3,3," + clock);
            } finally {
                Files.deleteIfExists(hold);
            }
        }
    }

    @org.junit.jupiter.api.Test
    void sharedLogRejectsAnArrayClockBeforeAck(@TempDir Path dir) throws Exception {
        refuseInexact(true, true, dir, "local_time_array_field", "ordinary",
                "[" + java.time.LocalDateTime.MAX + "]", RowValueError.LOCAL_DATE_OUT_OF_RANGE);
    }

    private static void refuseInexact(boolean shared, boolean duringCdc, Path dir, String option,
            String exact, String invalid, RowValueError expected) throws Exception {
        var source = Files.createDirectory(dir.resolve("source"));
        var target = Files.createDirectory(dir.resolve("target"));
        var input = source.resolve("orders.csv");
        var output = target.resolve("orders.csv");
        String header = "id,seq,dict";
        Files.writeString(input, header + "\n1,1," + (duringCdc ? exact : invalid) + "\n");
        try (var storage = PreparedNativeStore.create(); var server = InProcessServer.startPrepared(storage)) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID, Files.readAllBytes(E2eConnectorJar.buildInto(dir)));
            control.discoverSchema("src_orders", E2eConnectorJar.CONNECTOR_ID,
                    Map.of("uri", source.toString(), option, "dict", "resume_offsets", true));
            apply(control, source, target, option + ": dict, resume_offsets: true", shared,
                    duringCdc ? "snapshot_and_cdc" : "snapshot_only");
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            if (duringCdc) {
                Await.until("the exact snapshot to land", () -> Files.exists(output)
                                && !control.snapshotTables(PIPELINE).isEmpty()
                                && control.snapshotTables(PIPELINE).values().stream().allMatch(table -> table.landed()),
                        () -> "failure=" + control.failure(PIPELINE));
                assertThat(Files.readAllLines(output)).containsExactly(header, "1,1," + exact);
                Files.writeString(input, "2,2," + invalid + "\n", java.nio.file.StandardOpenOption.APPEND);
            }
            var failure = Await.answered("the row refusal", () -> control.failure(PIPELINE));
            assertThat(failure.toString()).doesNotContain(invalid);
            if (invalid.startsWith("[")) assertThat(failure.toString()).doesNotContain(invalid.substring(1, invalid.length() - 1));
            assertThat(failure.code()).isEqualTo(expected.code());
            String targetType = expected == RowValueError.LOCAL_DATE_OUT_OF_RANGE ? "BSON Date" : "Decimal128";
            assertThat(failure.params()).containsOnlyKeys("targetType").containsEntry("targetType", targetType);
            assertThat(control.state(PIPELINE)).contains(PipelineState.FAILED);
            if (duringCdc) {
                assertThat(Files.readAllLines(output)).containsExactly(header, "1,1," + exact);
                assertThat(control.ackedChangeSeq(PIPELINE)).isEmpty();
            } else {
                assertThat(output).doesNotExist();
            }
        }
    }

    private static void apply(ControlPlane control, Path source, Path target, String options, boolean shared,
            String readMode) {
        Map<String, String> resources = new LinkedHashMap<>();
        resources.put("source.tap.yml", """
                version: tapstate/v1
                kind: source
                id: src_orders
                connector: e2e_file
                config: { uri: "%s", %s }
                mode: cdc
                tables: [orders]
                """.formatted(source, options));
        resources.put("target.tap.yml", """
                version: tapstate/v1
                kind: source
                id: tgt_orders
                connector: e2e_file
                config: { uri: "%s" }
                """.formatted(target));
        resources.put("pipeline.tap.yml", """
                version: tapstate/v1
                kind: pipeline
                id: map_keys
                source: [{ id: src_orders, srs: %s }]
                settings: { read_mode: %s }
                serve:
                  from: orders
                  sync: [{ source: tgt_orders }]
                """.formatted(shared, readMode));
        control.apply(resources);
    }
}
