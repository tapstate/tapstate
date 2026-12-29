package io.tapstate.e2e;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.control.HeartbeatEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.pdk.apis.annotations.TapConnectorClass;
import io.tapdata.pdk.apis.consumer.StreamReadConsumer;
import io.tapdata.pdk.apis.context.TapConnectionContext;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapstate.core.logging.PipelineAttribution;
import io.tapstate.e2e.connector.CsvConnector;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.jar.Attributes;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.jar.Manifest;
import org.slf4j.MDC;

/** An offset-aware source journal, packaged as a normal PDK connector for recovery witnesses. */
public final class CdcRecoveryFixture {
    static final String REJECT_LOG_OWNER = "reject-log-owner";
    static final String REJECT_SOURCE_INIT = "reject-source-init";
    static final String SOURCE_INIT_FAILURE = "Fixture source initialization was refused";
    static final String REJECT_SOURCE_OFFSET = "reject-source-offset";
    static final String SOURCE_OFFSET_FAILURE = "Fixture source position was unavailable";

    private static final String JOURNAL = "changes.log";
    private static final String SPEC = "cdc-recovery-spec.json";

    private CdcRecoveryFixture() {}

    static byte[] connectorJar(Path delegate) throws IOException, URISyntaxException {
        Manifest manifest = new Manifest();
        manifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
        manifest.getMainAttributes().put(Attributes.Name.IMPLEMENTATION_VERSION, "1.0");
        manifest.getMainAttributes().put(new Attributes.Name("PDK-API-Version"), "2.0.8");
        manifest.getMainAttributes().put(Attributes.Name.CLASS_PATH, delegate.toAbsolutePath().toUri().toString());
        var resource = CdcRecoveryFixture.class.getClassLoader().getResource("io/tapstate/e2e/");
        if (resource == null) throw new AssertionError("the recovery fixture was not compiled");
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (JarOutputStream out = new JarOutputStream(bytes, manifest);
                var classes = Files.list(Path.of(resource.toURI()))) {
            for (Path file : classes.filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().startsWith("CdcRecoveryFixture"))
                    .filter(path -> path.getFileName().toString().endsWith(".class")).sorted().toList()) {
                put(out, "io/tapstate/e2e/" + file.getFileName(), Files.readAllBytes(file));
            }
            put(out, SPEC, ("{\"properties\":{\"id\":\"e2e_file\"},"
                    + "\"dataTypes\":{\"string\":{\"to\":\"TapString\",\"byte\":65535}}}")
                    .getBytes(StandardCharsets.UTF_8));
        }
        return bytes.toByteArray();
    }

    static void change(Path source, long sequence, String table, String id, String before, String after)
            throws IOException {
        changeAt(source, sequence, Instant.now(), table, id, before, after);
    }

    static void changeAt(Path source, long sequence, Instant time, String table, String id, String before, String after)
            throws IOException {
        append(source, sequence + "," + time.toEpochMilli() + ","
                + table + "," + id + "," + before + "," + after + "\n");
    }

    static void heartbeat(Path source, long sequence) throws IOException {
        changeAt(source, sequence, Instant.now(), "", "", "", "");
    }

    static void deliverUntimedChangeOnWorker(Path source) throws IOException {
        Files.createFile(source.resolve("untimed-worker-delivery"));
    }

    static void updates(Path source, long firstSequence, int count, String table, String id) throws IOException {
        StringBuilder batch = new StringBuilder();
        long timestamp = System.currentTimeMillis();
        for (int i = 0; i < count; i++) {
            batch.append(firstSequence + i).append(',').append(timestamp).append(',').append(table)
                    .append(',').append(id).append(',').append(i == 0 ? "Low" : i % 2 == 0 ? "High" : "Low")
                    .append(',').append(i % 2 == 0 ? "Low" : "High").append('\n');
        }
        append(source, batch.toString());
    }

    private static void append(Path source, String changes) throws IOException {
        Path journal = source.resolve(JOURNAL);
        Path staged = Files.createTempFile(source, "journal-", ".staging");
        try {
            Files.writeString(staged, (Files.exists(journal) ? Files.readString(journal) : "") + changes);
            Files.move(staged, journal, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(staged);
        }
    }

    static List<Path> streams(Path source) {
        try (var files = Files.list(source)) {
            return files.filter(path -> path.getFileName().toString().startsWith("stream-"))
                    .sorted().toList();
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    static List<String> lines(Path file) {
        try {
            return Files.exists(file) ? Files.readAllLines(file) : List.of();
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    static long heldWrites(Path signals) {
        try (var files = Files.list(signals)) {
            return files.filter(path -> path.getFileName().toString().startsWith("waiting-")).count();
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    private static void put(JarOutputStream out, String name, byte[] bytes) throws IOException {
        out.putNextEntry(new JarEntry(name));
        out.write(bytes);
        out.closeEntry();
    }

    /** Snapshot discovery and target writes use the existing fixture; its tail uses a resumable journal. */
    @TapConnectorClass(SPEC)
    public static final class Connector extends CsvConnector {

        private volatile boolean stopped;

        @Override
        public void registerCapabilities(ConnectorFunctions functions, TapCodecsRegistry codecs) {
            super.registerCapabilities(functions, codecs);
            var write = functions.getWriteRecordFunction();
            functions.supportWriteRecord((context, events, table, result) -> {
                Object configured = context.getConnectionConfig().getObject("hold_writes");
                if (configured != null) {
                    Path signals = Path.of(String.valueOf(configured));
                    if (!Files.exists(signals.resolve("release"))) {
                        // Identify each call entering the existing hold without changing its release or interrupt checks.
                        Files.writeString(signals.resolve("waiting-" + Thread.currentThread().threadId()), "");
                    }
                }
                write.writeRecord(context, events, table, value -> {
                    // Simulate a connector that applies the write and returns without a result callback.
                    if (configured != null && Files.exists(Path.of(String.valueOf(configured)).resolve("omit-result"))) return;
                    Object replyHold=context.getConnectionConfig().getObject("hold_result");
                    Object replyId=context.getConnectionConfig().getObject("hold_result_id");
                    Path signals=replyHold == null ? null : Path.of(String.valueOf(replyHold));
                    boolean held=signals != null && !Files.exists(signals.resolve("release")) && events.stream().anyMatch(event ->
                            event instanceof TapInsertRecordEvent inserted && String.valueOf(inserted.getAfter().get("id")).equals(String.valueOf(replyId)));
                    if (held) holdActualResult(signals);
                    try { result.accept(value); }
                    finally { if (held) signal(signals.resolve("returned")); }
                });
            });
            functions.supportTimestampToStreamOffset((context, startTime) -> positionAt(context, startTime))
                    .supportStreamRead((context, tables, offset, size, consumer) ->
                            tail(context, tables, offset, size, consumer));
        }

        /** Keeps a completed physical write inside its original call even when member shutdown interrupts it. */
        private static void holdActualResult(Path signals) {
            signal(signals.resolve("held")); boolean interrupted=false;
            long deadline=System.nanoTime()+Duration.ofSeconds(60).toNanos();
            try {
                while (!Files.exists(signals.resolve("release"))) {
                    if (System.nanoTime()>=deadline) throw new AssertionError("the test did not release its target result");
                    if (Thread.interrupted()) interrupted=true;
                    java.util.concurrent.locks.LockSupport.parkNanos(java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(10));
                }
            } finally { if (interrupted) Thread.currentThread().interrupt(); }
        }
        private static void signal(Path path) {
            try { Files.createDirectories(path.getParent()); Files.writeString(path,""); }
            catch (IOException failure) { throw new UncheckedIOException(failure); }
        }

        @Override
        public void init(TapConnectionContext context) {
            Path source = directory(context);
            String owner = MDC.get(PipelineAttribution.MDC_KEY);
            if (owner != null && lines(source.resolve(REJECT_LOG_OWNER)).contains(owner) && streams(source).isEmpty()) {
                throw new IllegalStateException("The fixture reserves shared startup for a Pipeline");
            }
            if (Files.exists(source.resolve(REJECT_SOURCE_INIT))) {
                throw new IllegalStateException(SOURCE_INIT_FAILURE);
            }
            super.init(context);
            stopped = false;
        }

        @Override
        public void stop(TapConnectionContext context) {
            stopped = true;
            super.stop(context);
        }

        private static Map<String, Long> positionAt(TapConnectionContext context, Long startTime) {
            if (Files.exists(directory(context).resolve(REJECT_SOURCE_OFFSET))) {
                throw new IllegalStateException(SOURCE_OFFSET_FAILURE);
            }
            long sequence = 0;
            for (Change change : changes(directory(context))) {
                if (startTime == null || change.timestamp() <= startTime) sequence = change.sequence();
            }
            return position(sequence);
        }

        private void tail(TapConnectionContext context, List<String> tables, Object offset, int size,
                StreamReadConsumer consumer) throws InterruptedException {
            if (!(offset instanceof Map<?, ?> position) || !(position.get("sequence") instanceof Number number)) {
                throw new IllegalArgumentException("the recovery fixture requires its recorded source position");
            }
            long delivered = number.longValue();
            Path source = directory(context);
            Path witness = source.resolve("stream-" + ProcessHandle.current().pid() + "-" + UUID.randomUUID());
            // Publish attribution with START in one rename. Keep the first line usable by offset checks.
            String generation = MDC.get(PipelineAttribution.STATE_GENERATION_MDC_KEY);
            String owner = MDC.get(PipelineAttribution.MDC_KEY) + (generation == null ? "" : "@" + generation);
            note(witness, "START " + delivered + " " + String.join("|", tables)
                    + "\nOWNER " + owner + "\nTHREAD " + Thread.currentThread().threadId() + " " + Instant.now());
            consumer.streamReadStarted();
            try {
                while (!stopped && !Thread.currentThread().isInterrupted()
                        && !Files.exists(source.resolve("end-stream"))) {
                    if (Files.exists(source.resolve("untimed-worker-delivery"))) {
                        var event = TapInsertRecordEvent.create().table(tables.getFirst())
                                .after(Map.of("id", "untimed", "priority", "invalid"));
                        event.setReferenceTime(null);
                        event.setTime(null);
                        long next = delivered + 1;
                        Thread worker = Thread.ofVirtual().uncaughtExceptionHandler(
                                (thread, failure) -> note(witness, "CALLBACK_FAILED"))
                                .start(() -> consumer.accept(List.of(event), position(next)));
                        worker.join();
                        var later = new Change(next + 1, System.currentTimeMillis(), tables.getFirst(),
                                "later", "", "valid");
                        note(witness, "CALLBACK_RETRIED");
                        try {
                            consumer.accept(List.of(later.event()), position(later.sequence()));
                        } catch (RuntimeException failure) {
                            note(witness, "CALLBACK_REJECTED");
                            throw failure;
                        }
                        return;
                    }
                    List<TapEvent> batch = new ArrayList<>();
                    long through = delivered;
                    for (Change change : changes(source)) {
                        if (change.sequence() <= delivered) continue;
                        if (change.table().isEmpty()) {
                            if (through == delivered) {
                                through = change.sequence();
                                batch.add(new HeartbeatEvent().init());
                            }
                            break;
                        }
                        through = change.sequence();
                        if (tables.contains(change.table())) batch.add(change.event());
                        if (batch.size() >= size) break;
                    }
                    if (through > delivered) {
                        if (!batch.isEmpty()) {
                            long started = System.nanoTime();
                            consumer.accept(batch, position(through));
                            note(witness, "BATCH " + delivered + " " + through + " " + batch.size()
                                    + " " + Duration.ofNanos(System.nanoTime() - started).toMillis());
                        }
                        delivered = through;
                    }
                    if (!pausedBetweenPolls(20)) {
                        break;
                    }
                }
            } finally {
                note(witness, "END " + delivered);
                consumer.streamReadEnded();
            }
        }

        private static Path directory(TapConnectionContext context) {
            return Path.of(String.valueOf(context.getConnectionConfig().getObject("uri")));
        }

        private static Map<String, Long> position(long sequence) {
            LinkedHashMap<String, Long> position = new LinkedHashMap<>();
            position.put("sequence", sequence);
            return position;
        }

        private static void note(Path witness, String text) {
            try {
                Path staged = Files.createTempFile(witness.getParent(), "witness-", ".staging");
                try {
                    Files.writeString(staged, (Files.exists(witness) ? Files.readString(witness) : "") + text + "\n");
                    Files.move(staged, witness, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                } finally {
                    Files.deleteIfExists(staged);
                }
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        }

        private static List<Change> changes(Path source) {
            List<Change> changes = new ArrayList<>();
            for (String line : lines(source.resolve(JOURNAL))) {
                if (line.isBlank()) continue;
                String[] values = line.split(",", -1);
                if (values.length != 6) throw new IllegalArgumentException("invalid recovery journal entry: " + line);
                changes.add(new Change(Long.parseLong(values[0]), Long.parseLong(values[1]),
                        values[2], values[3], values[4], values[5]));
            }
            return changes;
        }

        private record Change(long sequence, long timestamp, String table, String id, String before, String after) {
            TapEvent event() {
                Map<String, Object> afterRow = Map.of("id", id, "priority", after);
                if (before.isEmpty()) {
                    return TapInsertRecordEvent.create().table(table).referenceTime(timestamp).after(afterRow);
                }
                return TapUpdateRecordEvent.create().table(table).referenceTime(timestamp)
                        .before(Map.of("id", id, "priority", before)).after(afterRow);
            }
        }
    }
}
