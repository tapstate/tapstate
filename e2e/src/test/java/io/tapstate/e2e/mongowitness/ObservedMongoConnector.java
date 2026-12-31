package io.tapstate.e2e.mongowitness;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.pdk.apis.TapConnector;
import io.tapdata.pdk.apis.annotations.TapConnectorClass;
import io.tapdata.pdk.apis.context.TapConnectionContext;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.apis.entity.TestItem;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapstate.core.logging.PipelineAttribution;

import org.slf4j.MDC;

import java.io.ByteArrayOutputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardWatchEventKinds;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Test-only observation around an unchanged real Mongo connector artifact. The manifest's class path
 * gives the real implementation and its resources the same product-owned loader as this observer.
 */
@TapConnectorClass("observed-mongo-spec.json")
public final class ObservedMongoConnector implements TapConnector {
    private final TapConnector delegate;

    public ObservedMongoConnector() {
        try {
            delegate = getClass().getClassLoader().loadClass("io.tapdata.mongodb.MongodbConnector")
                    .asSubclass(TapConnector.class).getDeclaredConstructor().newInstance();
        } catch (ReflectiveOperationException failure) {
            throw new AssertionError("cannot load the real Mongo connector witness", failure);
        }
    }

    @Override
    public void registerCapabilities(ConnectorFunctions functions, TapCodecsRegistry codecs) {
        delegate.registerCapabilities(functions, codecs);
        Path relationalSnapshot = witnessPath("mongo-relational-snapshot-witness-path.txt");
        if (relationalSnapshot != null) {
            functions.supportWriteRecord(LatencyWitness.relationalSnapshotTarget(relationalSnapshot, functions.getWriteRecordFunction()));
            return;
        }
        Path nestSnapshot = witnessPath("mongo-nest-snapshot-witness-path.txt");
        if (nestSnapshot != null) {
            functions.supportBatchRead(LatencyWitness.snapshotSource(nestSnapshot, functions.getBatchReadFunction()));
            functions.supportWriteRecord(LatencyWitness.nestSnapshotTarget(nestSnapshot, functions.getWriteRecordFunction()));
            return;
        }
        Path aggregateSnapshot = witnessPath("mongo-aggregate-snapshot-witness-path.txt");
        if (aggregateSnapshot != null) {
            functions.supportBatchRead(LatencyWitness.aggregateSnapshotSource(aggregateSnapshot, functions.getBatchReadFunction()));
            functions.supportWriteRecord(LatencyWitness.aggregateSnapshotTarget(aggregateSnapshot, functions.getWriteRecordFunction()));
            return;
        }
        Path unwindSnapshot = witnessPath("mongo-unwind-snapshot-witness-path.txt");
        if (unwindSnapshot != null) {
            functions.supportBatchRead(LatencyWitness.snapshotSource(unwindSnapshot, functions.getBatchReadFunction()));
            functions.supportWriteRecord(LatencyWitness.unwindSnapshotTarget(unwindSnapshot, functions.getWriteRecordFunction()));
            return;
        }
        Path filteredSnapshot = witnessPath("mongo-filter-snapshot-witness-path.txt");
        Path snapshot = filteredSnapshot == null ? witnessPath("mongo-snapshot-witness-path.txt") : filteredSnapshot;
        if (snapshot != null) {
            if (filteredSnapshot != null) {
                functions.supportBatchRead(LatencyWitness.snapshotSource(snapshot, functions.getBatchReadFunction()));
            }
            functions.supportWriteRecord(LatencyWitness.snapshotTarget(snapshot, functions.getWriteRecordFunction()));
            return;
        }
        Path nestLive = witnessPath("mongo-nest-live-witness-path.txt");
        if (nestLive != null) {
            functions.supportWriteRecord(LatencyWitness.nestBacklogTarget(nestLive, functions.getWriteRecordFunction()));
            functions.supportStreamRead(LatencyWitness.nestLiveSource(nestLive, functions.getStreamReadFunction()));
            return;
        }
        Path joinDimension = witnessPath("mongo-join-dimension-live-witness-path.txt");
        if (joinDimension != null) {
            functions.supportStreamRead(LatencyWitness.joinDimensionSource(joinDimension, functions.getStreamReadFunction()));
            functions.supportWriteRecord(LatencyWitness.joinDimensionTarget(joinDimension, functions.getWriteRecordFunction()));
            return;
        }
        Path aggregateLive = witnessPath("mongo-aggregate-live-witness-path.txt");
        if (aggregateLive != null) {
            functions.supportWriteRecord(LatencyWitness.aggregateLiveTarget(aggregateLive, functions.getWriteRecordFunction()));
            functions.supportStreamRead(LatencyWitness.aggregateLiveSource(aggregateLive, functions.getStreamReadFunction()));
            return;
        }
        Path unionLatency = witnessPath("mongo-union-latency-witness-path.txt");
        Path latency = unionLatency == null ? witnessPath("mongo-latency-witness-path.txt") : unionLatency;
        Path nestBacklog = witnessPath("mongo-nest-backlog-witness-path.txt");
        if (nestBacklog != null) {
            functions.supportWriteRecord(LatencyWitness.nestBacklogTarget(nestBacklog, functions.getWriteRecordFunction()));
            functions.supportStreamRead(LatencyWitness.source(nestBacklog, functions.getStreamReadFunction(), true));
            return;
        }
        Path aggregateBacklog = witnessPath("mongo-aggregate-backlog-witness-path.txt");
        if (aggregateBacklog != null) {
            functions.supportWriteRecord(LatencyWitness.aggregateBacklogTarget(aggregateBacklog, functions.getWriteRecordFunction()));
            functions.supportStreamRead(LatencyWitness.source(aggregateBacklog, functions.getStreamReadFunction(), true));
            return;
        }
        Path unwindBacklog = witnessPath("mongo-unwind-backlog-witness-path.txt");
        Path unwindLatency = witnessPath("mongo-unwind-latency-witness-path.txt");
        Path unwind = unwindBacklog == null ? unwindLatency : unwindBacklog;
        if (unwind != null) {
            functions.supportWriteRecord(LatencyWitness.unwindMemberTarget(unwind, functions.getWriteRecordFunction()));
            functions.supportStreamRead(LatencyWitness.source(unwind, functions.getStreamReadFunction(), unwindBacklog != null));
            return;
        }
        Path backlog = witnessPath("mongo-backlog-witness-path.txt");
        Path measurement = latency == null ? backlog : latency;
        if (measurement != null) {
            functions.supportWriteRecord(LatencyWitness.target(measurement, functions.getWriteRecordFunction()));
            functions.supportStreamRead(LatencyWitness.source(measurement, functions.getStreamReadFunction(),
                    backlog != null || unionLatency != null));
            return;
        }
        Path roots = witnessPath("mongo-root-writes.txt");
        if (roots != null) {
            functions.supportWriteRecord(WriteTableWitness.roots(roots, functions.getWriteRecordFunction()));
            return;
        }
        Path permit = witnessPath("mongo-write-permit-path.txt");
        if (permit != null) {
            var write = functions.getWriteRecordFunction();
            functions.supportWriteRecord((context, events, table, consumer) -> {
                if (table.getId().equals(permit.getFileName().toString())) {
                    awaitWritePermit(permit);
                }
                write.writeRecord(context, events, table, consumer);
            });
            return;
        }
        Path firstFiling = witnessPath("mongo-first-filing-write-witness-path.txt");
        if (firstFiling != null) {
            functions.supportWriteRecord(WriteTableWitness.recordScoped(firstFiling, functions.getWriteRecordFunction()));
            return;
        }
        Path witness = witnessPath("mongo-write-witness-path.txt");
        if (witness == null) throw new AssertionError("missing write witness path");
        var original = functions.getWriteRecordFunction();
        if (original == null) throw new AssertionError("real Mongo connector registered no writer");
        functions.supportWriteRecord(WriteTableWitness.record(witness, original));
        var stream = functions.getStreamReadFunction();
        if (stream != null) {
            functions.supportStreamRead((context, tables, offset, size, consumer) -> {
                Path tail = witness.resolveSibling(witness.getFileName() + ".tail");
                Path pipeline = witness.resolveSibling(witness.getFileName() + ".tail-pipeline");
                boolean observe = !Files.exists(pipeline)
                        || Files.readString(pipeline).equals(MDC.get(PipelineAttribution.MDC_KEY));
                if (observe) {
                    String start = "START " + (Files.exists(witness.resolveSibling(witness.getFileName() + ".observe-start-second"))
                            ? sourceStartSecond(offset) : offset);
                    appendTailObservation(tail, start);
                }
                Path calls = witness.resolveSibling(witness.getFileName() + ".delegate-calls");
                String call = Files.exists(calls) ? UUID.randomUUID().toString() : null;
                try {
                    // An opt-in fixture barrier pins cursor selection before source backlog forwarding.
                    awaitTailRelease(witness.resolveSibling(witness.getFileName() + ".hold-tail"));
                    Path oldReopenHold = witness.resolveSibling(witness.getFileName() + ".hold-old-only-reopen");
                    String oldTable = heldTable(oldReopenHold, tables);
                    if (oldTable != null && tables.equals(List.of(oldTable))) awaitTailRelease(oldReopenHold);
                    Path newcomerHold = witness.resolveSibling(witness.getFileName() + ".hold-newcomer-tail");
                    String heldTable = heldTable(newcomerHold, tables);
                    boolean fresh = Files.exists(witness.resolveSibling(witness.getFileName() + ".fresh-start"));
                    if (heldTable != null && (!fresh || tables.equals(List.of(heldTable)))) {
                        awaitTailRelease(newcomerHold, witness.resolveSibling(witness.getFileName() + ".newcomer-gate"),
                                call == null ? UUID.randomUUID().toString() : call, heldTable, offset,
                                fresh ? sourceStartSecond(offset) : null);
                    }
                    if (call != null) appendTailObservation(calls, "ENTER " + call + " " + Instant.now()
                            + " " + String.join(",", tables));
                    try {
                        stream.streamRead(context, tables, offset, size, consumer);
                    } finally {
                        if (call != null) appendTailObservation(calls, "EXIT " + call + " " + Instant.now());
                    }
                } finally {
                    if (observe) {
                        appendTailObservation(tail, "END");
                    }
                }
            });
        }
    }

    private static long sourceStartSecond(Object offset) {
        if (offset instanceof Map<?, ?> position) {
            Object cdcOffset = position.get("cdcOffset");
            if (cdcOffset instanceof Integer second) {
                return Integer.toUnsignedLong(second);
            }
            if (cdcOffset instanceof Map<?, ?> operationTime
                    && Boolean.TRUE.equals(operationTime.get("mongodb_v4_operation_time"))
                    && operationTime.get("seconds") instanceof Integer second
                    && operationTime.get("inc") instanceof Integer) {
                return Integer.toUnsignedLong(second);
            }
        }
        throw new AssertionError("the real Mongo connector did not receive a timestamp position");
    }

    private Path witnessPath(String resource) {
        try (InputStream in = getClass().getClassLoader().getResourceAsStream(resource)) {
            return in == null ? null : Path.of(new String(in.readAllBytes(), StandardCharsets.UTF_8));
        } catch (IOException failure) {
            throw new AssertionError("cannot read witness path", failure);
        }
    }

    private static void awaitWritePermit(Path permit) throws IOException, InterruptedException {
        Path directory = permit.getParent();
        if (!Files.isDirectory(directory) || Files.deleteIfExists(permit)) return;
        try (var changes = directory.getFileSystem().newWatchService()) {
            try {
                directory.register(changes, StandardWatchEventKinds.ENTRY_CREATE);
            } catch (NoSuchFileException released) {
                return;
            }
            // Recheck after registration so a permit issued during setup is also consumed.
            long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(3);
            while (Files.isDirectory(directory) && !Files.deleteIfExists(permit)) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) throw new AssertionError("snapshot fixture write permit was not released");
                var changed = changes.poll(remaining, TimeUnit.NANOSECONDS);
                if (changed != null) {
                    changed.pollEvents();
                    changed.reset();
                }
            }
        }
    }

    static String heldTable(Path hold, List<String> tables) throws IOException {
        try {
            String table = Files.readString(hold);
            return tables.contains(table) ? table : null;
        } catch (NoSuchFileException released) {
            return null;
        }
    }

    static void awaitTailRelease(Path hold) throws IOException, InterruptedException {
        awaitTailRelease(hold, null, null, null, null);
    }

    static void awaitTailRelease(Path hold, Path journal, String call, String table, Object offset)
            throws IOException, InterruptedException {
        awaitTailRelease(hold, journal, call, table, offset, null);
    }

    private static void awaitTailRelease(Path hold, Path journal, String call, String table, Object offset,
            Long startSecond) throws IOException, InterruptedException {
        if (!Files.exists(hold)) return;
        try (var changes = hold.getFileSystem().newWatchService()) {
            hold.toAbsolutePath().getParent().register(changes, StandardWatchEventKinds.ENTRY_DELETE);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
            boolean held = journal != null && Files.exists(hold);
            if (held) appendTailObservation(journal, "HELD " + call + " " + table + " " + encodedResume(offset)
                    + (startSecond == null ? "" : " " + startSecond));
            boolean released = false;
            try {
                while (Files.exists(hold)) {
                    long remaining = deadline - System.nanoTime();
                    if (remaining <= 0) throw new AssertionError("tail fixture barrier was not released");
                    var changed = changes.poll(remaining, TimeUnit.NANOSECONDS);
                    if (changed != null) {
                        changed.pollEvents();
                        if (!changed.reset() && Files.exists(hold))
                            throw new AssertionError("tail fixture directory disappeared");
                    }
                }
                released = true;
            } finally {
                if (held) appendTailObservation(journal, (released ? "RELEASED " : "ABORTED ") + call);
            }
        }
    }

    // The held call reports the position it will actually pass to the connector.
    private static String encodedResume(Object offset) throws IOException {
        if (offset == null) return "-";
        // Use the same serialization as the persisted connector position.
        try (var bytes = new ByteArrayOutputStream(); var out = new ObjectOutputStream(bytes)) {
            out.writeObject(offset);
            out.flush();
            return Base64.getEncoder().encodeToString(bytes.toByteArray());
        }
    }

    private static void appendTailObservation(Path tail, String observation) throws IOException {
        // Stop interrupts the stream thread. Record its return with non-interruptible file I/O so
        // observing teardown neither clears that interrupt nor turns it into a channel failure.
        try (var out = new FileOutputStream(tail.toFile(), true)) {
            out.write((observation + "\n").getBytes(StandardCharsets.UTF_8));
        }
    }

    @Override
    public void init(TapConnectionContext context) throws Throwable {
        delegate.init(context);
    }

    @Override
    public void lightInit(TapConnectionContext context) throws Throwable {
        delegate.lightInit(context);
    }

    @Override
    public void stop(TapConnectionContext context) throws Throwable {
        delegate.stop(context);
    }

    @Override
    public void discoverSchema(TapConnectionContext context, List<String> tables, int size,
                               Consumer<List<TapTable>> consumer) throws Throwable {
        delegate.discoverSchema(context, tables, size, consumer);
    }

    @Override
    public ConnectionOptions connectionTest(TapConnectionContext context, Consumer<TestItem> consumer) throws Throwable {
        return delegate.connectionTest(context, consumer);
    }

    @Override
    public int tableCount(TapConnectionContext context) throws Throwable {
        return delegate.tableCount(context);
    }
}
