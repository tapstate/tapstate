package io.tapstate.e2e;

import io.tapstate.testsupport.DockerGate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code tail} shows a change to any row, and gives back what it held when the client goes.
 *
 * <p>Two commands watch a collection and they differ in what they watch: {@code watch} holds one row
 * and redraws it, {@code tail} reports every change to the whole collection. Said that way the
 * difference sounds obvious, and it is exactly the kind of difference an implementation can lose while
 * both commands still appear to work - a {@code tail} built by polling one row would look right until
 * somebody changed a different one.
 *
 * <p>So the row that changes is deliberately not the one {@code watch} would be holding. That makes
 * the two commands answer differently about the same event, which is the only way to show from outside
 * that the difference is real rather than a difference in what the help text says.
 *
 * <p>The third assertion is about what is left behind. A follow holds a connector instance for as long
 * as it is open, and instances are capped for the host; the leak this guards - a client that walked
 * away leaving its follow running - reports nothing at all when it happens. It surfaces much later, as
 * somebody else being refused, with nothing connecting the two. There is no count to read from out
 * here, so the cap itself is made to answer: every place is taken, given back, and then asked for
 * again. A follow that outlives its client leaves that last request refused.
 */
class TailIT {

    private static final Duration TIMEOUT = Duration.ofSeconds(60);

    private static final String USER = "e2e";
    private static final String PASSWORD = "e2e-password";
    private static final String SOURCE_ID = "src_rows";
    private static final String COLLECTION = "orders";

    /** How many rows are there to change; the one changed is deliberately not the first. */
    private static final int SEEDED_ROWS = 5;
    private static final int CHANGED_ROW = 4;

    /**
     * The host's ceiling on live connector instances. Named here rather than read from the product: a
     * test that asked the product how many it allows would agree with it however wrong it was.
     */
    private static final int CEILING = 16;
    private static final int POOLED_QUERIES = 1;
    private static final int SIMULTANEOUS_FOLLOWS = CEILING - POOLED_QUERIES;

    /**
     * Cursor movement up over the lines already drawn - what the in-place view writes to put its next
     * frame over the last one. A pattern rather than a literal because the count is the height of the
     * frame before it, which is a fact about the row rather than about redrawing.
     */
    private static final String CURSOR_UP = "\\[\\d+A";

    @TempDir
    private Path connectorJars;

    @TempDir
    private Path dataDirectory;

    private final Map<Integer, String> notes = new LinkedHashMap<>();
    private final AtomicInteger released = new AtomicInteger();
    private final AtomicReference<Throwable> releaseFailure = new AtomicReference<>();
    private String previousConnectorsDir;

    @BeforeAll
    static void requireDocker() {
        DockerGate.require();
    }

    @BeforeEach
    void publishTheConnectorJar() {
        E2eConnectorJar.buildTailUpdateInto(connectorJars);
        previousConnectorsDir = System.setProperty("tapstate.e2e.connectors-dir", connectorJars.toString());
    }

    @AfterEach
    void restoreTheConnectorsDirectory() {
        if (previousConnectorsDir == null) {
            System.clearProperty("tapstate.e2e.connectors-dir");
        } else {
            System.setProperty("tapstate.e2e.connectors-dir", previousConnectorsDir);
        }
    }

    @Test
    void reportsAChangeToARowNothingWasHoldingAndGivesTheInstanceBackAfterwards() throws IOException, ReflectiveOperationException {
        seed(SEEDED_ROWS);

        try (PreparedNativeStore storage = PreparedNativeStore.create(USER, PASSWORD);
             InProcessServer server = InProcessServer.startPrepared(storage)) {
            ControlPlane control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            server.observeTailReleases(released::incrementAndGet, failure -> releaseFailure.compareAndSet(null, failure));
            String connector = E2eConnectorJar.BROWSABLE_CONNECTOR_ID;
            control.registerConnector(connector, ConnectorJars.bytesFor(connector));
            control.apply(Map.of("src_rows.tap.yml", sourceYaml()));

            // (1) A change to a row nobody named reaches a tail. Driven on a pipe on purpose: this is
            // the command that is meant to work in one, and it is the difference the refusal that
            // watch gives in a pipe points at.
            try {
                try (CliProcess tail = CliProcess.onAPipe(Map.of("TAPSTATE_PASSWORD", PASSWORD),
                        "-c", server.baseUrl().toString(), "-u", USER,
                        "tail", SOURCE_ID + "." + COLLECTION)) {
                    awaitFollowing(tail);
                    change(CHANGED_ROW);
                    tail.awaitOutput(seen -> seen.contains(marker(CHANGED_ROW)), TIMEOUT,
                            "the change to row " + CHANGED_ROW + " to reach a tail of the whole collection");
                    assertThat(tail.alive()).as("the tail stays open after showing the update").isTrue();
                    Files.createFile(dataDirectory.resolve(TailUpdateCsvConnector.ARM_CLOSE));
                }

                // Hold the real connector's stop while the next same-source follow is attempted.
                await(() -> Files.exists(dataDirectory.resolve(TailUpdateCsvConnector.CLOSING)),
                        "the CLI connector to enter stop");
                try (ControlPlane.Follow refused = control.follow(SOURCE_ID, COLLECTION, null)) {
                    assertThat(refused.awaitClose(TIMEOUT, "a refusal while the CLI connector is closing"))
                            .isEqualTo("1008 TS0060024");
                }
                assertThat(released.get()).as("the CLI slot is still held during the refusal").isZero();
            } finally {
                Files.createFile(dataDirectory.resolve(TailUpdateCsvConnector.RELEASE_CLOSE));
            }
            awaitReleases(1, "the CLI follow to return its slot");

            // Run capacity before watch so an in-flight watch query cannot occupy a pooled instance.
            verifyCapacity(control);
            seed(SEEDED_ROWS);

            // (2) The control group, and the reason (1) says anything. The same event, watched by the
            // other command holding a different row, must not show up - otherwise "tail follows the
            // whole collection" is a sentence about a command that behaves identically to its
            // neighbour. On a terminal because watch refuses a pipe, which is its own case.
            // No filter: unasked, watch holds the first row the database hands back, which for this
            // connector is the first in the file. Which row that is does not have to be guaranteed for
            // the assertion below to hold - it only has to not be the one that changes.
            try (CliProcess watch = CliProcess.onATerminal(Map.of("TAPSTATE_PASSWORD", PASSWORD),
                    "-c", server.baseUrl().toString(), "-u", USER,
                    "watch", SOURCE_ID + "." + COLLECTION)) {
                String firstFrame = watch.awaitOutput(seen -> seen.contains("row-1"), TIMEOUT,
                        "watch to draw the row it was asked to hold");
                // The first frame is drawn where the prompt left off, so it carries no cursor movement.
                // Asserted so that the one below is read off a frame that really did replace this one.
                assertThat(firstFrame)
                        .as("the first frame this command draws")
                        .doesNotContainPattern(CURSOR_UP);

                change(CHANGED_ROW);
                // Then change the row it *is* holding. Its arrival is what makes the absence above a
                // fact rather than a wait: the two changes are ordered, so once the second has been
                // drawn the first has already been seen and not drawn.
                String held = "held-and-changed";
                change(1, held);
                String shown = watch.awaitOutput(seen -> seen.contains(held), TIMEOUT,
                        "watch to redraw the row it is holding after that row changed");
                assertThat(shown)
                        .as("what watch drew while a row it was not holding changed")
                        .doesNotContain(marker(CHANGED_ROW));
                // It redrew rather than appended. This is the one place that says so on the lane every
                // change runs through: the witness that drives this command against a pipeline needs real
                // connector jars, so on an ordinary run it does not execute at all - and the bytes being
                // asserted here are the whole of drawing in place, and the reason this command refuses to
                // run down a pipe.
                assertThat(shown)
                        .as("what watch wrote to put the new frame over the old one")
                        .containsPattern(CURSOR_UP);
            }
        }
    }

    private void verifyCapacity(ControlPlane control) {
        List<ControlPlane.Follow> holding = new ArrayList<>();
        try {
            long readyDeadline = System.nanoTime() + TIMEOUT.toNanos();
            for (int taken = 0; taken < SIMULTANEOUS_FOLLOWS; taken++) {
                holding.add(control.follow(SOURCE_ID, COLLECTION, null));
                // The upgrade can finish before the server returns its collection-query lease.
                int ready = taken + 2; // Include the earlier CLI tail.
                await(() -> fixtureCount(TailUpdateCsvConnector.READY_PREFIX) >= ready, readyDeadline,
                        "capacity follow " + (taken + 1) + " to finish sampling its starting rows");
            }
            assertThat(fixtureCount(TailUpdateCsvConnector.QUERY_PREFIX))
                    .as("the pooled query instances used for collection checks")
                    .isEqualTo(POOLED_QUERIES);

            String pulse = "all-follows-update";
            change(3, pulse);
            long deadline = System.nanoTime() + TIMEOUT.toNanos();
            for (int index = 0; index < holding.size(); index++) {
                holding.get(index).awaitFrame(frame -> isUpdate(frame, 3, "row-3", pulse),
                        Duration.ofNanos(Math.max(0, deadline - System.nanoTime())),
                        "capacity follow " + (index + 1) + " to receive the same row update");
            }
            try (ControlPlane.Follow refused = control.follow(SOURCE_ID, COLLECTION, null)) {
                assertThat(refused.awaitClose(TIMEOUT, "the refusal of a follow past the ceiling"))
                        .isEqualTo("1008 TS0060033");
            }

            // Leave all the other reservations in use. Only releasing this one can make room.
            holding.removeFirst().close();
            awaitReleases(2, "one capacity follow to return its slot");
            try (ControlPlane.Follow afterwards = control.follow(SOURCE_ID, COLLECTION, null)) {
                await(() -> fixtureCount(TailUpdateCsvConnector.READY_PREFIX) >= CEILING + 1,
                        "the replacement follow to finish sampling its starting rows");
                change(2);
                afterwards.awaitFrame(frame -> isUpdate(frame, 2, "row-2", marker(2)), TIMEOUT,
                        "the replacement follow to receive a fresh change");
            }
        } finally {
            holding.forEach(ControlPlane.Follow::close);
        }
        awaitReleases(CEILING + 1, "all successful follows to return their slots");
    }

    private static boolean isUpdate(Map<String, Object> frame, int row, String oldNote, String newNote) {
        String id = String.valueOf(row);
        return "UPDATE".equals(frame.get("kind"))
                && frame.get("before") instanceof Map<?, ?> before
                && frame.get("after") instanceof Map<?, ?> after
                && id.equals(before.get("id"))
                && id.equals(after.get("id"))
                && oldNote.equals(before.get("note"))
                && newNote.equals(after.get("note"));
    }

    private void awaitFollowing(CliProcess tail) {
        String readiness = "tail-ready-";
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        for (int nudge = 0; System.nanoTime() - deadline < 0; nudge++) {
            if (tail.output().contains(readiness)) {
                return;
            }
            if (!tail.alive()) {
                break;
            }
            change(1, readiness + nudge);
            sleep();
        }
        if (!tail.output().contains(readiness)) {
            throw new AssertionError("the CLI did not receive its row 1 readiness update within " + TIMEOUT
                    + "; it had written:\n" + tail.output());
        }
    }

    private int fixtureCount(String prefix) {
        try (var paths = Files.list(dataDirectory)) {
            return Math.toIntExact(paths.filter(path -> path.getFileName().toString().startsWith(prefix)).count());
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    private void awaitReleases(int count, String what) {
        await(() -> {
            Throwable failure = releaseFailure.get();
            if (failure != null) {
                throw new AssertionError("failed to close a tail subscription while waiting for " + what, failure);
            }
            return released.get() == count;
        }, what);
    }

    private static void await(BooleanSupplier condition, String what) {
        await(condition, System.nanoTime() + TIMEOUT.toNanos(), what);
    }

    private static void await(BooleanSupplier condition, long deadline, String what) {
        while (System.nanoTime() - deadline < 0) {
            if (condition.getAsBoolean()) {
                return;
            }
            sleep();
        }
        throw new AssertionError("waited " + TIMEOUT + " for " + what);
    }

    private void seed(int rows) {
        for (int row = 1; row <= rows; row++) {
            notes.put(row, "row-" + row);
        }
        writeRows();
    }

    private void change(int row) {
        change(row, marker(row));
    }

    private void change(int row, String note) {
        notes.replace(row, note);
        writeRows();
    }

    private void writeRows() {
        StringBuilder csv = new StringBuilder("id,note\n");
        notes.forEach((row, note) -> csv.append(row).append(',').append(note).append('\n'));
        FileEndpoints.replaceTable(dataDirectory.resolve(COLLECTION + ".csv"), csv.toString());
    }

    private static String marker(int row) {
        return "changed-row-" + row;
    }

    private String sourceYaml() {
        return """
                version: tapstate/v1
                kind: source
                id: src_rows
                connector: mongodb
                config: { uri: "%s" }
                """.formatted(dataDirectory);
    }

    private static void sleep() {
        try {
            Thread.sleep(250);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("interrupted waiting for a follow to come up", e);
        }
    }
}
