package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.spi.store.SrsConsumerId;
import io.tapstate.testsupport.DockerGate;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * A PostgreSQL slot used by SRS belongs to the shared capture chain. Stopping a pipeline with retained
 * state preserves its read position. Clearing a pipeline detaches it without retiring the shared chain,
 * even when it was the last consumer. Explicitly stopping the Source releases the reader, and
 * reopening the Source lets a later start use the retained slot.
 * The witness reads the source database's actual slots and checks that CDC still reaches the target.
 */
class SharedPostgresSlotRetentionIT {

    private static final Duration BOUND = Duration.ofSeconds(180);

    private static final String SOURCE_ID = "src_pg";
    private static final String TARGET_ID = "tgt_mongo";
    private static final String ORDERS = "orders";
    private static final String CUSTOMERS = "customers";

    @BeforeAll
    static void requireDockerAndRealConnectors() {
        DockerGate.require();
        RealConnectorGate.require("postgres", "mongodb");
    }

    @ParameterizedTest
    @EnumSource(Tiers.class)
    void clearingPipelinesKeepsTheSharedSlot(Tiers tier) throws Exception {
        String suffix = tier.name().toLowerCase(Locale.ROOT);
        Map<String, Object> source = SharedPostgres.settings("purge_slot_" + suffix);
        createTables(source);
        String targetUri = SharedMongo.replicaSetUrl("purge_slot_target_" + suffix);
        String p = "purge_p_" + suffix;
        String q = "purge_q_" + suffix;

        try (PreparedNativeStore storage = PreparedNativeStore.create();
                ServerHandle server = tier.launch(storage); MongoEndpoints mongo = new MongoEndpoints();
                NativeSrsDocuments documents = new NativeSrsDocuments(storage)) {
            long appPid = server instanceof RealProcessServer process ? process.pid() : ProcessHandle.current().pid();
            System.out.printf("postgres slot witness tier=%s appPid=%d database=%s%n",
                    tier, appPid, source.get("database"));
            ControlPlane control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector("postgres", ConnectorJars.bytesFor("postgres"));
            control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
            Map<String, String> resources = new LinkedHashMap<>();
            resources.put(SOURCE_ID + ".tap.yml", sourceYaml(source));
            resources.put(TARGET_ID + ".tap.yml", targetYaml(targetUri));
            resources.put(p + ".tap.yml", Workspaces.pipelineYaml(p, SOURCE_ID, TARGET_ID, ORDERS));
            resources.put(q + ".tap.yml", Workspaces.pipelineYaml(q, SOURCE_ID, TARGET_ID, CUSTOMERS));
            control.apply(resources);
            control.discoverSchema(SOURCE_ID, "postgres", discoveryConfig(source));
            Target target = new Target(mongo, targetUri);

            // ---- a stop that keeps the state keeps the slot ----------------------------------------
            start(control, p);
            carry(source, target, ORDERS, 1);
            String first = PostgresSlots.only(source).name();

            control.stop(p, false);
            awaitState(control, p, PipelineState.STOPPED);
            assertThat(PostgresSlots.names(source)).as("kept by a stop that kept the state").containsExactly(first);
            start(control, p);
            carry(source, target, ORDERS, 2);
            assertThat(PostgresSlots.names(source)).as("and read through again").containsExactly(first);

            // ---- two pipelines on the chain --------------------------------------------------------
            start(control, q);
            carry(source, target, CUSTOMERS, 1);
            assertThat(PostgresSlots.names(source)).as("one slot for the chain, whoever reads it")
                    .containsExactly(first);

            String pConsumer = SrsConsumerId.of(p, SOURCE_ID).value();
            String qConsumer = SrsConsumerId.of(q, SOURCE_ID).value();
            String chain = onlyChainWith(documents, Set.of(pConsumer, qConsumer));
            String capture = documents.chain(chain).getString("captureId");
            assertThat(capture).isNotBlank();
            assertThat(control.srsDetails(SOURCE_ID, "")).containsEntry("capture", capture);

            control.stop(p, true);
            awaitState(control, p, PipelineState.STOPPED);
            awaitConsumers(documents, chain, Set.of(qConsumer));
            carry(source, target, CUSTOMERS, 30);
            assertThat(PostgresSlots.names(source)).as("q still reads through it").containsExactly(first);
            control.stop(q, false);
            awaitState(control, q, PipelineState.STOPPED);
            start(control, q);
            carry(source, target, CUSTOMERS, 2);
            assertThat(PostgresSlots.names(source))
                    .as("q's next start still finds the slot: clearing p let go of nothing of the chain's")
                    .containsExactly(first);

            awaitConsumers(documents, chain, Set.of(qConsumer));
            var beforeLastClear = activeOriginalSlot(source, first, "last pipeline clear");
            recordSlot(tier, chain, "before-last-pipeline-clear", beforeLastClear);
            control.stop(q, true);
            awaitState(control, q, PipelineState.STOPPED);
            awaitConsumers(documents, chain, Set.of());
            var afterLastClear = awaitSourceReader(control, source, first, capture);
            recordSlot(tier, chain, "last-pipeline-cleared", afterLastClear);
            assertSameReaderAcrossClear("last pipeline clear", beforeLastClear, afterLastClear);
            recordSlot(tier, chain, "source-log-stopped",
                    stopSourceReader(control, source, first, capture, afterLastClear));

            // ---- clearing and starting again, as restart --rerun does -------------------------------
            setSourceLog(control, source, true);
            recordSlot(tier, chain, "source-log-reopened", awaitSourceReader(control, source, first, capture));
            startKeepingTarget(control, p);
            carry(source, target, ORDERS, 3);
            assertThat(PostgresSlots.names(source)).containsExactly(first);
            control.stop(p, true);
            awaitState(control, p, PipelineState.STOPPED);
            startKeepingTarget(control, p);
            carry(source, target, ORDERS, 4);
            assertThat(PostgresSlots.names(source)).as("the rerun reads through the original shared slot")
                    .containsExactly(first);

            awaitConsumers(documents, chain, Set.of(pConsumer));

            // ---- clearing a pipeline alone on its chain --------------------------------------------
            var beforeSolitaryClear = activeOriginalSlot(source, first, "solitary pipeline clear");
            recordSlot(tier, chain, "before-solitary-pipeline-clear", beforeSolitaryClear);
            control.stop(p, true);
            awaitState(control, p, PipelineState.STOPPED);
            awaitConsumers(documents, chain, Set.of());
            var afterSolitaryClear = awaitSourceReader(control, source, first, capture);
            recordSlot(tier, chain, "solitary-pipeline-cleared", afterSolitaryClear);
            assertSameReaderAcrossClear("solitary pipeline clear", beforeSolitaryClear, afterSolitaryClear);
            recordSlot(tier, chain, "solitary-source-log-stopped",
                    stopSourceReader(control, source, first, capture, afterSolitaryClear));
        }
    }

    /** Starts {@code pipeline} and waits until it runs and its source is being read through a slot. */
    private static void start(ControlPlane control, String pipeline) {
        control.lifecycle(pipeline, LifecycleVerb.START);
        awaitState(control, pipeline, PipelineState.RUNNING);
    }

    /** A new full load after purge intentionally keeps the target rows from the preceding run. */
    private static void startKeepingTarget(ControlPlane control, String pipeline) {
        control.startAnswering(pipeline, "target-not-empty", "keep");
        awaitState(control, pipeline, PipelineState.RUNNING);
    }

    /**
     * Inserts row {@code id} into {@code table} and waits for it at the target: the pipeline reading it is
     * then carrying changes through the slot, not only holding one.
     *
     * <p>An empty transaction is committed just before the row, so the row never begins exactly where the
     * position a resumed capture started from ends. A capture resuming from a position recorded after a commit
     * skips a change that begins there (tapstate/tapstate#639). That defect is not what this test measures, and
     * the row it would skip is the one each segment relies on to show that a pipeline still reads through the
     * slot.
     */
    private static void carry(Map<String, Object> source, Target target, String table, int id) throws Exception {
        Await.until("a slot on " + source.get("database") + " held by a reader", BOUND,
                () -> PostgresSlots.active(source), () -> String.valueOf(PostgresSlots.of(source)));
        try (Connection connection = SharedPostgres.connect(source);
                Statement statement = connection.createStatement()) {
            statement.execute("SELECT pg_current_xact_id()");
            statement.execute("INSERT INTO " + table + " (id, name) VALUES (" + (100 + id) + ", 'r" + id + "')");
        }
        Await.until("row " + (100 + id) + " of " + table + " at the target", BOUND,
                () -> target.holds(table, 100 + id), () -> String.valueOf(target.ids(table)));
    }

    private static String onlyChainWith(NativeSrsDocuments documents, Set<String> consumers) {
        return Await.answered("both pipelines attached to the same mining chain", BOUND,
                () -> {
                    List<String> matches = documents.miningChainIds().stream()
                            .filter(chain -> documents.consumersOf(chain).equals(consumers))
                            .toList();
                    assertThat(matches).hasSizeLessThanOrEqualTo(1);
                    return matches.stream().findFirst();
                });
    }

    private static void awaitConsumers(NativeSrsDocuments documents, String chain, Set<String> expected) {
        Await.until("original chain consumers to be " + expected, BOUND,
                () -> documents.chain(chain) != null && documents.consumersOf(chain).equals(expected),
                () -> "chain=" + documents.chain(chain) + ", consumers=" + documents.consumersOf(chain));
    }

    private static PostgresSlots.Slot awaitSourceReader(ControlPlane control, Map<String, Object> source,
            String name, String capture) {
        return awaitSourceSlot(control, source, name, capture, true, OptionalLong.empty(),
                "the enabled Source to keep the original slot active without pipeline readers").slots().getFirst();
    }

    private static PostgresSlots.Slot stopSourceReader(ControlPlane control, Map<String, Object> source,
            String name, String capture, PostgresSlots.Slot expectedReader) {
        var current = activeOriginalSlot(source, name, "Source close");
        assertThat(current.activePid())
                .as("Source close must start with the reader observed after the clear: expected=%s, current=%s",
                        expectedReader, current)
                .isEqualTo(expectedReader.activePid());
        long started = System.nanoTime();
        long deadline = started + BOUND.toNanos();
        setSourceLog(control, source, false);
        var reading = awaitSourceSlot(control, source, name, capture, false, OptionalLong.of(deadline),
                "the original shared slot to remain without an active reader");
        var slot = reading.slots().getFirst();
        Duration elapsed = Duration.ofNanos(reading.observedAtNanos() - started);
        System.out.printf("postgres slot witness database=%s capture=%s phase=source-close-duration elapsed=%s%n",
                source.get("database"), capture, elapsed);
        return slot;
    }

    private static SlotReading awaitSourceSlot(ControlPlane control, Map<String, Object> source,
            String name, String capture, boolean active, OptionalLong deadline, String description) {
        String state = active ? "RUNNING" : "STOPPED";
        var lastSource = new AtomicReference<SourceLogObservation>();
        var lastSlots = new AtomicReference<SlotReading>();
        String expected = description + " (capture=" + capture + ", logsEnabled=" + active
                + ", logState=" + state + ", slot=" + name + ", active=" + active + ")";
        BooleanSupplier read = () -> {
            if (deadlinePassed(deadline)) {
                return false;
            }
            var details = control.srsDetails(SOURCE_ID, "");
            var observation = new SourceLogObservation(details.get("capture"), details.get("logsEnabled"),
                    details.get("logState"));
            lastSource.set(observation);
            if (!observation.matches(capture, active, state) || deadlinePassed(deadline)) {
                return false;
            }
            List<PostgresSlots.Slot> slots = PostgresSlots.of(source);
            long observedAt = System.nanoTime();
            lastSlots.set(new SlotReading(observation, slots, observedAt));
            return (deadline.isEmpty() || observedAt - deadline.getAsLong() <= 0)
                    && originalSlotHasActivity(slots, name, active);
        };
        Supplier<String> diagnostic = () -> {
            var observation = lastSource.get();
            var reading = lastSlots.get();
            if (observation == null) {
                return "Source and slots not read before the deadline";
            }
            if (reading != null && reading.source() == observation) {
                return observation + ", slots=" + reading.slots();
            }
            return observation + ", slots not read in this poll"
                    + (reading == null ? " or any earlier poll" : ", last sampled slots=" + reading.slots());
        };
        if (deadline.isPresent()) {
            awaitSourceClose(expected, deadline.getAsLong(), read, diagnostic);
        } else {
            Await.until(expected, BOUND, read, diagnostic);
        }
        return lastSlots.get();
    }

    private static boolean deadlinePassed(OptionalLong deadline) {
        return deadline.isPresent() && System.nanoTime() - deadline.getAsLong() > 0;
    }

    private static void awaitSourceClose(String expected, long deadline, BooleanSupplier read,
            Supplier<String> diagnostic) {
        while (true) {
            if (read.getAsBoolean()) {
                return;
            }
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                throw new AssertionError("timed out at the Source close deadline (bound " + BOUND
                        + ") waiting for " + expected + "; last read " + diagnostic.get());
            }
            try {
                Await.pauseBeforeNextPoll(Duration.ofNanos(Math.min(remaining, Duration.ofMillis(250).toNanos())));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError("interrupted while waiting for " + expected, interrupted);
            }
        }
    }

    private record SlotReading(SourceLogObservation source, List<PostgresSlots.Slot> slots, long observedAtNanos) {
    }

    private record SourceLogObservation(Object capture, Object logsEnabled, Object logState) {
        boolean matches(String expectedCapture, boolean enabled, String state) {
            return expectedCapture.equals(capture) && Boolean.valueOf(enabled).equals(logsEnabled)
                    && state.equals(logState);
        }
    }

    private static boolean originalSlotHasActivity(List<PostgresSlots.Slot> slots, String name, boolean active) {
        return slots.size() == 1 && slots.getFirst().name().equals(name)
                && slots.getFirst().active() == active && (slots.getFirst().activePid() != null) == active;
    }

    private static PostgresSlots.Slot activeOriginalSlot(Map<String, Object> source, String name, String phase) {
        var slot = PostgresSlots.only(source);
        assertThat(originalSlotHasActivity(List.of(slot), name, true))
                .as("%s requires an active reader on original slot %s before the clear: %s", phase, name, slot)
                .isTrue();
        return slot;
    }

    private static void assertSameReaderAcrossClear(String phase, PostgresSlots.Slot before,
            PostgresSlots.Slot after) {
        assertThat(after.activePid())
                .as("%s must keep the original reader: before=%s, after=%s", phase, before, after)
                .isEqualTo(before.activePid());
    }

    private static void recordSlot(Tiers tier, String chain, String phase, PostgresSlots.Slot slot) {
        System.out.printf("postgres slot witness tier=%s chain=%s phase=%s slot=%s%n", tier, chain, phase, slot);
    }

    private static void setSourceLog(ControlPlane control, Map<String, Object> source, boolean enabled) {
        String path = "/api/sources/" + SOURCE_ID;
        var current = control.sourceRequest("GET", path, null, null, 200);
        control.sourceRequest("PUT", path, Map.of(
                "id", SOURCE_ID, "connector", "postgres", "mode", "cdc", "config", discoveryConfig(source),
                "tables", List.of(Map.of("type", "literal", "name", ORDERS),
                        Map.of("type", "literal", "name", CUSTOMERS)),
                "srs", Map.of("enabled", enabled)), current.headers().firstValue("ETag").orElseThrow(), 200);
    }

    private static void awaitState(ControlPlane control, String pipeline, PipelineState state) {
        Await.until(pipeline + " to reach " + state, BOUND,
                () -> control.state(pipeline).filter(state::equals).isPresent(),
                () -> control.state(pipeline) + ", logs: " + control.logs(pipeline));
    }

    private static void createTables(Map<String, Object> source) throws Exception {
        try (Connection connection = SharedPostgres.connect(source);
                Statement statement = connection.createStatement()) {
            for (String table : List.of(ORDERS, CUSTOMERS)) {
                statement.execute("DROP TABLE IF EXISTS " + table);
                statement.execute("CREATE TABLE " + table + " (id INT PRIMARY KEY, name VARCHAR(64))");
                statement.execute("ALTER TABLE " + table + " REPLICA IDENTITY FULL");
                statement.execute("INSERT INTO " + table + " (id, name) VALUES (1, 'seed')");
            }
        }
    }

    /** The target collections, read by primary key. */
    private record Target(MongoEndpoints mongo, String uri) {

        boolean holds(String table, int id) {
            return ids(table).contains(String.valueOf(id));
        }

        List<String> ids(String table) {
            return mongo.documents(EndpointAddress.uri(uri), table).stream()
                    .map(document -> String.valueOf(document.get("id")))
                    .toList();
        }
    }

    private static Map<String, Object> discoveryConfig(Map<String, Object> settings) {
        Map<String, Object> config = new LinkedHashMap<>();
        config.put("host", settings.get("host"));
        config.put("port", settings.get("port"));
        config.put("database", settings.get("database"));
        config.put("schema", "public");
        config.put("user", settings.get("username"));
        config.put("password", settings.get("password"));
        return config;
    }

    private static String sourceYaml(Map<String, Object> settings) {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: postgres
                config: { host: %s, port: %s, database: %s, schema: public, user: %s, password: %s }
                mode: cdc
                tables: [ %s, %s ]
                """
                .formatted(SOURCE_ID, settings.get("host"), settings.get("port"), settings.get("database"),
                        settings.get("username"), settings.get("password"), ORDERS, CUSTOMERS);
    }

    private static String targetYaml(String targetUri) {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: mongodb
                config: { uri: "%s" }
                """
                .formatted(TARGET_ID, targetUri);
    }
}
