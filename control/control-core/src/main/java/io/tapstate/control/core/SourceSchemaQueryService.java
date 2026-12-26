package io.tapstate.control.core;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.spi.store.SchemaStore;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.Objects;
import java.util.Optional;

/**
 * The Source-scoped read side of schema discovery. It reads the Source's latest matching connection
 * discovery, then projects it through the tables that Source declares. Connection schema reads remain
 * separate because they intentionally report every table discovery found.
 */
public final class SourceSchemaQueryService {

    private final ArtifactStore artifacts;
    private final SchemaStore schemas;

    public SourceSchemaQueryService(ArtifactStore artifacts, SchemaStore schemas) {
        this.artifacts = Objects.requireNonNull(artifacts, "artifacts");
        this.schemas = Objects.requireNonNull(schemas, "schemas");
    }

    /**
     * Returns the Source's latest selected discovery, or empty when it has never been discovered.
     * A missing Source is a coded Source-not-found error rather than an indistinguishable empty read.
     */
    public Optional<SchemaReport> find(String sourceId) {
        return find(sourceId, false, null);
    }

    /** Only a selector change can reuse the discovery already witnessed by a reviewed proposal. */
    public record DiscoveryBinding(String configuration, String withoutSelectors) {
        static DiscoveryBinding capture(SourceResource source) {
            var identity = new SourceResource(source.id(), source.metadata(), source.connector(), source.config(),
                    source.mode(), null, source.srs(), source.execution(), source.experimental());
            return new DiscoveryBinding(CanonicalHash.of(source), CanonicalHash.of(identity));
        }
    }

    /** Request-local record of the configurations that actually supplied the selected tables. */
    public static final class DiscoveryRead {
        private final Map<String, DiscoveryBinding> previous;
        private final Map<String, DiscoveryBinding> used = new HashMap<>();

        public DiscoveryRead(Map<String, DiscoveryBinding> previous) {
            this.previous = Map.copyOf(previous);
        }

        Map<String, DiscoveryBinding> usedBy(Set<String> sourceIds) {
            var selected = new HashMap<>(used);
            selected.keySet().retainAll(sourceIds);
            return Map.copyOf(selected);
        }
    }

    /** Builder evidence must belong to the current Source, even across a same-connector replacement. */
    public Optional<SchemaReport> findForCurrentConfiguration(String sourceId, DiscoveryRead read) {
        return find(sourceId, true, read);
    }

    private Optional<SchemaReport> find(String sourceId, boolean requireCurrent, DiscoveryRead read) {
        Objects.requireNonNull(sourceId, "sourceId");
        SourceResource source = artifacts.readableInventory("source", sourceId).resources().stream().findFirst()
                .filter(SourceResource.class::isInstance)
                .map(SourceResource.class::cast)
                .orElseThrow(() -> new TapstateException(SourceError.NOT_FOUND, Map.of("id", sourceId), null));
        var current = requireCurrent ? DiscoveryBinding.capture(source) : null;
        var discovery = current == null ? schemas.get(source.id())
                : schemas.getForConfiguration(source.id(), current.configuration());
        if (current != null && read != null) {
            var previous = read.previous.get(sourceId);
            if (discovery.isEmpty() && previous != null && !current.configuration().equals(previous.configuration())
                    && current.withoutSelectors().equals(previous.withoutSelectors())) {
                // Project the published generation through the current table permissions below.
                discovery = schemas.getForConfiguration(source.id(), previous.configuration());
                current = previous;
            }
            if (discovery.isPresent()) read.used.put(sourceId, current);
        }
        return discovery
                .filter(discovered -> discovered.connectorId().equals(source.connector()))
                .map(discovered -> new SchemaReport(
                        discovered.connectionId(),
                        discovered.connectorId(),
                        SourceTableScope.select(source, discovered.model().tables()).stream()
                                .map(SchemaReport.Table::from)
                                .toList(),
                        discovered.discoveredAt()));
    }
}
