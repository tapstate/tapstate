package io.tapstate.spi.store;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Disposable copies scoped to a physical capture, snapshot or ring reader.
 * A hit grants no publication, replay, checkpoint or event-range authority.
 */
public interface SrsPublishedModels extends AutoCloseable {
    interface Provider {
        SrsPublishedModels openPublishedModels();
    }

    /** Internal projections retain the keys selected in one MongoDB snapshot, never a moving latest. */
    interface Selection {
        /** The projection may be retried and must not publish mutable state. */
        <T> Optional<Map<String, T>> snapshotSelection(String chain, Map<String, String> rings,
                java.util.function.Function<SrsModel, T> project);
        <T> Map<SrsModelKey, T> baselineSelection(java.util.Set<SrsModelKey> keys,
                java.util.function.Function<SrsModel, T> project);
    }

    record Heads(SrsChainState chain, SrsConsumerProgress progress,
            Optional<Map<String, SrsModelKey>> published, Map<String, SrsLogBounds> bounds,
            Map<String, SrsModel> bodies) {}

    interface StartupReader {
        Optional<Heads> startupHeads(SrsConsumerContext context, Map<String, String> rings);
    }

    static Optional<Map<String, SrsModelKey>> keys(Optional<Map<String, SrsModel>> models) {
        return models.map(rows -> rows.entrySet().stream().collect(
                java.util.stream.Collectors.toUnmodifiableMap(Map.Entry::getKey, entry -> entry.getValue().key())));
    }

    static Optional<Map<String, SrsModelKey>> select(SrsModelStore store, String chain, Map<String, String> rings) {
        return store instanceof Selection reader ? reader.snapshotSelection(chain, rings, SrsModel::key)
                : keys(store.publishedForNewSnapshot(chain, rings));
    }

    /** A remote reader can warm local copies after an authoritative batch proof. */
    interface BatchReader {
        boolean verifyReadEvents(SrsConsumerRun run, String table, String ring,
                List<SrsConsumerStore.ReadEvent> events, SrsPublishedModels copies);
    }

    void remember(SrsModel published);
    Optional<SrsModel> find(SrsModelKey key);
    @Override void close();
}
