package io.tapstate.e2e;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.pdk.apis.annotations.TapConnectorClass;
import io.tapdata.pdk.apis.consumer.StreamReadConsumer;
import io.tapdata.pdk.apis.context.TapConnectionContext;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapstate.e2e.connector.CsvConnector;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static java.nio.file.StandardWatchEventKinds.ENTRY_CREATE;
import static java.nio.file.StandardWatchEventKinds.ENTRY_MODIFY;
import static java.nio.file.StandardWatchEventKinds.OVERFLOW;

@TapConnectorClass("e2e-file-spec.json")
public final class TailUpdateCsvConnector extends CsvConnector {

    static final String ARM_CLOSE = "arm-close";
    static final String CLOSING = "closing";
    static final String RELEASE_CLOSE = "release-close";
    static final String QUERY_PREFIX = "query-";
    static final String READY_PREFIX = "ready-";

    private static final long RELEASE_RECHECK_NANOS = TimeUnit.MILLISECONDS.toNanos(10);

    private final String instance = UUID.randomUUID().toString();
    private volatile boolean streaming;
    private volatile boolean stopped;

    @Override
    public void registerCapabilities(ConnectorFunctions functions, TapCodecsRegistry codecs) {
        super.registerCapabilities(functions, codecs);
        var tableNames = functions.getGetTableNamesFunction();
        functions.supportGetTableNamesFunction((context, batchSize, consumer) -> {
            tableNames.tableNames(context, batchSize, consumer);
            Files.writeString(directory(context).resolve(QUERY_PREFIX + instance), "");
        });
        functions.supportStreamRead((context, tables, offset, size, consumer) ->
                readUpdates(context, tables.getFirst(), consumer));
    }

    @Override
    public void stop(TapConnectionContext context) {
        try {
            Path directory = directory(context);
            if (streaming && Files.deleteIfExists(directory.resolve(ARM_CLOSE))) {
                awaitCloseRelease(directory);
            }
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("TailIT connector stop was interrupted", failure);
        } finally {
            stopped = true;
            super.stop(context);
        }
    }

    private static void awaitCloseRelease(Path directory) throws IOException, InterruptedException {
        Path release = directory.resolve(RELEASE_CLOSE);
        try (var changes = directory.getFileSystem().newWatchService()) {
            directory.register(changes, ENTRY_CREATE);
            // Tell the witness we are closing only after the release notification can be received.
            Files.createFile(directory.resolve(CLOSING));
            long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
            while (!Files.exists(release)) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    throw new IllegalStateException("TailIT did not unblock connector stop");
                }
                // Some providers batch notifications. Keep the original release condition responsive.
                var changed = changes.poll(Math.min(remaining, RELEASE_RECHECK_NANOS), TimeUnit.NANOSECONDS);
                if (changed != null) {
                    changed.pollEvents();
                    if (!changed.reset() && !Files.exists(release)) {
                        throw new IOException("TailIT lost the directory watched for its release");
                    }
                }
            }
        }
    }

    private void readUpdates(TapConnectionContext context, String table, StreamReadConsumer consumer)
            throws IOException {
        Path directory = directory(context);
        Path file = directory.resolve(table + ".csv");
        try (var changes = directory.getFileSystem().newWatchService()) {
            // Register before taking the starting snapshot so a replacement cannot fall through a gap.
            directory.register(changes, ENTRY_CREATE, ENTRY_MODIFY);
            Map<String, String> previous = read(file);
            streaming = true;
            consumer.streamReadStarted();
            try {
                Files.createFile(directory.resolve(READY_PREFIX + instance));
                while (!stopped && !Thread.currentThread().isInterrupted()) {
                    // The bounded wait also checks for a stop when there are no file events.
                    var changed = changes.poll(100, TimeUnit.MILLISECONDS);
                    if (changed == null || stopped) {
                        continue;
                    }
                    boolean replaced = changed.pollEvents().stream().anyMatch(event ->
                            event.kind() == OVERFLOW || file.getFileName().equals(event.context()));
                    if (!changed.reset()) {
                        throw new IOException("TailIT lost the directory watched for table updates");
                    }
                    if (replaced) {
                        Map<String, String> current = read(file);
                        publishUpdates(table, previous, current, consumer);
                        previous = current;
                    }
                }
            } catch (InterruptedException stoppedByHost) {
                Thread.currentThread().interrupt();
            } finally {
                consumer.streamReadEnded();
            }
        }
    }

    private static void publishUpdates(String table, Map<String, String> previous, Map<String, String> current,
            StreamReadConsumer consumer) {
        if (!previous.keySet().equals(current.keySet())) {
            throw new IllegalStateException("TailIT updates must keep the original row identifiers");
        }
        List<TapEvent> changes = new ArrayList<>();
        for (var row : current.entrySet()) {
            String id = row.getKey();
            String oldNote = previous.get(id);
            String newNote = row.getValue();
            if (!oldNote.equals(newNote)) {
                changes.add(TapUpdateRecordEvent.create()
                        .table(table)
                        .referenceTime(System.currentTimeMillis())
                        .before(Map.of("id", id, "note", oldNote))
                        .after(Map.of("id", id, "note", newNote)));
            }
        }
        if (!changes.isEmpty()) {
            consumer.accept(changes, null);
        }
    }

    private static Map<String, String> read(Path file) throws IOException {
        Map<String, String> rows = new LinkedHashMap<>();
        var lines = Files.readAllLines(file);
        for (String line : lines.subList(1, lines.size())) {
            String[] values = line.split(",", 2);
            if (values.length != 2 || rows.putIfAbsent(values[0], values[1]) != null) {
                throw new IllegalStateException("Invalid TailIT fixture row");
            }
        }
        if (rows.size() != 5) {
            throw new IllegalStateException("TailIT requires the original five rows");
        }
        return rows;
    }

    private static Path directory(TapConnectionContext context) {
        return Path.of(String.valueOf(context.getConnectionConfig().getObject("uri")));
    }
}
