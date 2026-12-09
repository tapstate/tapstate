package io.tapstate.adapters.mongostore;

import java.util.Map;
import java.util.TreeMap;
import java.util.List;
import java.util.ArrayList;

/** Counts complete synchronous driver commands, including aggregate and getMore, without retaining bodies. */
public final class CloudReadCommandProbe implements AutoCloseable {
    private final Map<String, Integer> commands = new TreeMap<>();
    private final Map<String, Integer> collectionCommands = new TreeMap<>();
    private final Map<String, List<Integer>> cursorBatches = new TreeMap<>();
    private int completed;
    private boolean request;
    private long bytes;

    public CloudReadCommandProbe() {
        MongoCommandObservation.CURRENT.set(command -> {
            commands.merge(command, 1, Integer::sum);
            request = true;
        });
        MongoCommandObservation.BYTES.set(size -> {
            bytes += size;
            if (request) request = false;
            else completed++;
        });
        MongoCommandObservation.COLLECTIONS.set((command, collection) ->
                collectionCommands.merge(command + ":" + collection, 1, Integer::sum));
        MongoCommandObservation.CURSOR_BATCHES.set((namespace, rows) -> {
            var collection = namespace.substring(namespace.indexOf('.') + 1);
            cursorBatches.computeIfAbsent(collection, ignored -> new ArrayList<>()).add(rows);
        });
    }

    public Observation observation() {
        Map<String, List<Integer>> batches = new TreeMap<>();
        cursorBatches.forEach((collection, counts) -> batches.put(collection, List.copyOf(counts)));
        return new Observation(Map.copyOf(commands), completed, bytes, Map.copyOf(collectionCommands), Map.copyOf(batches));
    }
    public record Observation(Map<String, Integer> commands, int completed, long bytes,
            Map<String, Integer> collectionCommands, Map<String, List<Integer>> cursorBatches) {
        public int started() { return commands.values().stream().mapToInt(Integer::intValue).sum(); }
    }

    @Override public void close() {
        MongoCommandObservation.CURRENT.remove();
        MongoCommandObservation.BYTES.remove();
        MongoCommandObservation.COLLECTIONS.remove();
        MongoCommandObservation.CURSOR_BATCHES.remove();
    }
}
