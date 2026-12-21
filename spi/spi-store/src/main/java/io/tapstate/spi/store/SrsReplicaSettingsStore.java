package io.tapstate.spi.store;

import java.util.LinkedHashSet;
import java.util.Map;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Current authoring settings survive the CACHE incarnation holding the physical replica. */
public interface SrsReplicaSettingsStore {
    record Identity(String sourceId, String binding, String database, String schema, String table) {
        public Identity {
            if (sourceId == null || sourceId.isBlank() || binding == null || binding.isBlank() || table == null || table.isBlank()) {
                throw new IllegalArgumentException("invalid replica settings identity");
            }
            database = Objects.requireNonNullElse(database, "");
            schema = Objects.requireNonNullElse(schema, "");
        }
    }

    enum KeyKind { DISCOVERED, SELECTED, KEYLESS }

    record RowKey(KeyKind kind, List<String> fields) {
        public RowKey {
            Objects.requireNonNull(kind, "kind");
            fields = List.copyOf(fields);
            if (fields.isEmpty() != (kind == KeyKind.KEYLESS) || fields.stream().anyMatch(String::isBlank)
                    || new LinkedHashSet<>(fields).size() != fields.size()) throw new IllegalArgumentException("invalid replica row key");
        }
    }

    record Settings(Identity identity, boolean enabled, RowKey rowKey, long keyVersion) {
        public Settings {
            Objects.requireNonNull(identity, "identity");
            Objects.requireNonNull(rowKey, "rowKey");
            if (keyVersion < 1) throw new IllegalArgumentException("invalid replica row key version");
        }
    }

    Optional<Settings> get(Identity identity);

    default Map<Identity, Settings> getAll(List<Identity> identities) {
        var results = new java.util.HashMap<Identity, Settings>();
        for (var identity : identities) get(identity).ifPresent(settings -> results.put(identity, settings));
        return Map.copyOf(results);
    }

    default long configurationRevision() { throw new UnsupportedOperationException("CONFIG revision is unavailable"); }

    default List<Settings> enabled(String sourceId, String binding) { return List.of(); }

    /** Includes disabled tables so a restored replica DAG can retain their idle vertices. */
    default List<Settings> configured(String sourceId, String binding) { return enabled(sourceId, binding); }

    default long countEnabled(String sourceId, String binding) { return enabled(sourceId, binding).size(); }

    /** Counts enabled replicas by Source for the capture binding selected for each row of a page. */
    default Map<String, Long> countEnabled(Map<String, String> captureBySource) {
        var result = new java.util.HashMap<String, Long>();
        captureBySource.forEach((source, capture) -> result.put(source, countEnabled(source, capture)));
        return Map.copyOf(result);
    }

    /** The expected CONFIG revision must cover the original Source and published dependency checks. */
    Optional<Settings> compareAndSave(Identity identity, long expectedConfigurationRevision, boolean enabled, RowKey key);

    /** Reissues the saved key at a new version so the replica owner can drain and rebuild it. */
    default Optional<Settings> requestRebuild(Settings original, long expectedConfigurationRevision) { return Optional.empty(); }
}
