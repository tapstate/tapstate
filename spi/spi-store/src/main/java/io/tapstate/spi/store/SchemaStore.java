package io.tapstate.spi.store;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Persists the source model discovery normalizes off a connection, keyed by that connection's id: the
 * truth-layer store counterpart of {@link SchemaDiscoverer}. A pure interface (rule R2); it carries no
 * connector-framework or store-driver types.
 *
 * <p>The stored unit is the {@link DiscoveredSourceModel} envelope — the model plus the connector id
 * and discovery time the read face reports. The identity is the connection id. {@link #save} upserts
 * the envelope for its connection latest-only, so a re-discovery overwrites the previous one in place
 * rather than accumulating versions; {@link #get} returns the stored envelope for a connection, or
 * empty when none has been discovered.
 */
public interface SchemaStore {

    /** Committed discoveries made after subscription. Reconcile existing drafts when a subscription reopens. */
    default PublicationFeed watchPublications() {
        throw new UnsupportedOperationException("source discovery notifications unavailable");
    }

    interface PublicationFeed extends AutoCloseable {
        List<String> poll();
        @Override void close();
    }

    /** Upserts the discovery envelope for its connection id; latest-only, a re-discovery overwrites. */
    void save(DiscoveredSourceModel discovered);

    /** Returns the stored discovery envelope for the connection id, or empty if none has been discovered. */
    Optional<DiscoveredSourceModel> get(String connectionId);

    /** Only evidence from the same published generation and saved Source can authorize a design. */
    default Optional<DiscoveredSourceModel> getForConfiguration(String connectionId, String configurationHash) {
        // A store without discovery provenance cannot establish this match.
        return Optional.empty();
    }

    /** Returns stored discovery envelopes for the requested connection ids, batched where supported. */
    default Map<String, DiscoveredSourceModel> getAll(Set<String> connectionIds) {
        Objects.requireNonNull(connectionIds, "connectionIds");
        if (connectionIds.isEmpty()) return Map.of();
        var found = new LinkedHashMap<String, DiscoveredSourceModel>();
        for (String id : connectionIds) {
            get(id).ifPresent(model -> found.put(id, model));
        }
        return Map.copyOf(found);
    }

    record Provenance(String configurationHash, String artifactHash) {
        public Provenance {
            if (!configurationHash.matches("[0-9a-f]{64}") || !artifactHash.matches("[0-9a-f]{64}"))
                throw new IllegalArgumentException("Invalid discovery digest");
        }
    }

    record TableObservation(SourceTable table, String generation, Provenance provenance, String modelVersion) {
        public TableObservation(SourceTable table, String generation, Provenance provenance) {
            this(table, generation, provenance, null);
        }
    }
    default void save(DiscoveredSourceModel discovered, Provenance provenance, java.util.Map<String,String> validationModels) {
        save(discovered, provenance);
    }

    default void save(DiscoveredSourceModel discovered, Provenance provenance) {
        save(discovered);
    }

    /** Reads one previously discovered table in its published generation. */
    default Optional<TableObservation> observedTable(String connectionId, String table, Provenance expected,
                                                     java.time.Duration timeout) {
        return Optional.empty();
    }
}
