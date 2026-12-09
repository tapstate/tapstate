package io.tapstate.spi.store;

/**
 * Discovers the metadata a stored connection's source exposes by driving the configured connector's
 * schema discovery and normalizing it into a {@link SourceModel}: the streams (tables) with their
 * fields, primary key and indexes.
 *
 * <p>Only a failure that prevents discovery from running at all (the connector cannot be loaded /
 * level-gated, or throws out of its own discovery) surfaces as a coded exception. The port carries no
 * connector-framework types.
 *
 * <p>An {@link ExecutionPort}: it drives a connector, so it runs on the runtime side and control
 * reaches it only through the whitelisted probe seam.
 */
public interface SchemaDiscoverer extends ExecutionPort {

    /** Discovers the source model {@code config}'s connector exposes. */
    SourceModel discover(ConnectionConfig config);

    /** Attribution comes from the artifact actually opened by this discovery. */
    default Observation discoverWithArtifact(ConnectionConfig config) {
        return new Observation(discover(config), null);
    }
    record Observation(SourceModel model, String artifactHash, java.util.Map<String,String> validationModels) {
        public Observation(SourceModel model, String artifactHash) { this(model, artifactHash, java.util.Map.of()); }
        public Observation { validationModels = java.util.Map.copyOf(validationModels); }
    }
}
