package io.tapstate.spi.store;

/**
 * The persistence port: one store surface with ten concerns — the artifact truth layer, the pipeline
 * state store (whose transitions land only through the epoch-fencing compare-and-swap), the pipeline
 * desired-state store (plain upsert intent, the split counterpart to the state store), the connection
 * catalog, the discovered source-schema store, the connector distribution registry, the derived
 * connector catalog rows (one normalized capability row per registered connector), the latest
 * connection-test result per connection, the per-pipeline observation store (plain upsert latest
 * projection, read by the monitor read faces), the SRS meta store (one durable coordination
 * record per mining chain), the side record of the columns a step derives for itself, the editor-only
 * Pipeline canvas layout store, the cold layer under a stateful operator, and the channel holding what
 * such an operator could never assemble. A pure interface over the core ring only (rule R2); a store
 * backend (a database adapter) implements the sub-stores behind it.
 */
public interface StorePort {

    /** Read-only admission: this Pipeline must use its explicit full recovery instead of an ordinary start. */
    default boolean pipelineRecoveryRequired(String pipelineId) { return false; }

    record PipelineCatalogState(java.util.Optional<io.tapstate.core.lifecycle.Observation> observation,
            java.util.Optional<io.tapstate.core.lifecycle.DesiredState> desired,
            java.util.Optional<io.tapstate.core.common.TapstateException> intentFailure, boolean runningObservationUnavailable,
            io.tapstate.core.lifecycle.PipelineState checkpoint, PipelineIntentScope scope, boolean completedStopClear,
            io.tapstate.core.lifecycle.ObservationFailure stopClearFailure,
            io.tapstate.core.lifecycle.ObservationFailure startAdmissionFailure, boolean retiring) {
        public PipelineCatalogState(java.util.Optional<io.tapstate.core.lifecycle.Observation> observation,
                java.util.Optional<io.tapstate.core.lifecycle.DesiredState> desired,
                java.util.Optional<io.tapstate.core.common.TapstateException> intentFailure, boolean runningObservationUnavailable,
                io.tapstate.core.lifecycle.PipelineState checkpoint, PipelineIntentScope scope, boolean completedStopClear,
                io.tapstate.core.lifecycle.ObservationFailure stopClearFailure, boolean retiring) {
            this(observation, desired, intentFailure, runningObservationUnavailable, checkpoint, scope, completedStopClear,
                    stopClearFailure, null, retiring);
        }
        public PipelineCatalogState(java.util.Optional<io.tapstate.core.lifecycle.Observation> observation,
                java.util.Optional<io.tapstate.core.lifecycle.DesiredState> desired,
                java.util.Optional<io.tapstate.core.common.TapstateException> intentFailure, boolean runningObservationUnavailable,
                io.tapstate.core.lifecycle.PipelineState checkpoint, PipelineIntentScope scope, boolean completedStopClear,
                io.tapstate.core.lifecycle.ObservationFailure stopClearFailure,
                io.tapstate.core.lifecycle.ObservationFailure startAdmissionFailure) {
            this(observation, desired, intentFailure, runningObservationUnavailable, checkpoint, scope, completedStopClear,
                    stopClearFailure, startAdmissionFailure, false);
        }
        public PipelineCatalogState(java.util.Optional<io.tapstate.core.lifecycle.Observation> observation,
                java.util.Optional<io.tapstate.core.lifecycle.DesiredState> desired,
                java.util.Optional<io.tapstate.core.common.TapstateException> intentFailure, boolean runningObservationUnavailable,
                io.tapstate.core.lifecycle.PipelineState checkpoint, PipelineIntentScope scope, boolean completedStopClear,
                io.tapstate.core.lifecycle.ObservationFailure stopClearFailure) {
            this(observation, desired, intentFailure, runningObservationUnavailable, checkpoint, scope, completedStopClear,
                    stopClearFailure, null);
        }
        public PipelineCatalogState(java.util.Optional<io.tapstate.core.lifecycle.Observation> observation,
                java.util.Optional<io.tapstate.core.lifecycle.DesiredState> desired,
                java.util.Optional<io.tapstate.core.common.TapstateException> intentFailure, boolean runningObservationUnavailable,
                io.tapstate.core.lifecycle.PipelineState checkpoint, PipelineIntentScope scope, boolean completedStopClear) {
            this(observation, desired, intentFailure, runningObservationUnavailable, checkpoint, scope, completedStopClear, null);
        }
        public PipelineCatalogState(java.util.Optional<io.tapstate.core.lifecycle.Observation> observation,
                java.util.Optional<io.tapstate.core.lifecycle.DesiredState> desired,
                java.util.Optional<io.tapstate.core.common.TapstateException> intentFailure, boolean runningObservationUnavailable,
                io.tapstate.core.lifecycle.PipelineState checkpoint, PipelineIntentScope scope) {
            this(observation, desired, intentFailure, runningObservationUnavailable, checkpoint, scope, false);
        }
        public PipelineCatalogState(java.util.Optional<io.tapstate.core.lifecycle.Observation> observation,
                java.util.Optional<io.tapstate.core.lifecycle.DesiredState> desired,
                java.util.Optional<io.tapstate.core.common.TapstateException> intentFailure, boolean runningObservationUnavailable,
                io.tapstate.core.lifecycle.PipelineState checkpoint) {
            this(observation, desired, intentFailure, runningObservationUnavailable, checkpoint, null, false);
        }
        public PipelineCatalogState(java.util.Optional<io.tapstate.core.lifecycle.Observation> observation,
                java.util.Optional<io.tapstate.core.lifecycle.DesiredState> desired,
                java.util.Optional<io.tapstate.core.common.TapstateException> intentFailure, boolean runningObservationUnavailable) {
            this(observation, desired, intentFailure, runningObservationUnavailable, null, null, false);
        }
    }

    /** Batched ordinary display states. Absent ids use the original per-Pipeline read path. */
    default java.util.Map<String, PipelineCatalogState> pipelineCatalogStates(java.util.List<String> ids) {
        return java.util.Map.of();
    }

    /** The canonical, authoritative store of applied resources. */
    ArtifactStore artifacts();

    /** The pipeline state store; transitions land only through its fencing compare-and-swap. */
    StateStore state();

    /** The pipeline desired-state store; plain upsert intent, the split counterpart to {@link #state()}. */
    DesiredStore desired();

    /** The store of registered connection / connector-instance configurations. */
    CatalogStore catalog();

    /** The store of source models discovered off registered connections. */
    SchemaStore schemas();

    /** The connector distribution registry: registered connector artifacts and their bytes. */
    ConnectorRegistry connectors();

    /** The derived connector catalog rows: one normalized capability row per registered connector. */
    ConnectorCatalogStore connectorCatalog();

    /** The spec sources kept beside the derived rows, keyed by content hash. */
    ConnectorSpecStore connectorSpecs();

    /** The store of the latest connection-test result per connection. */
    ConnectionTestResultStore connectionTestResults();

    /** The per-pipeline observation store; plain upsert latest projection, read by the monitor read faces. */
    ObservationStore observations();

    /**
     * The per-pipeline history of movement samples: appended on a cadence, kept for a bounded time, read by
     * one pipeline and one time range. The one series among these stores; everything else is a latest state.
     */
    RateHistoryStore rateHistory();

    /** The SRS meta store: one durable offset / consumer-cursor / schema record per mining chain. */
    SrsMetaStore meta();

    /** Cluster-scoped owner leases for node sessions, pipeline actuation, capture and later operations. */
    default WorkloadClaimStore workloadClaims() {
        throw new UnsupportedOperationException("this store is not cluster-capable");
    }

    /** The majority-committed ACTIVE membership and monotonic topology revision. */
    default ClusterMembershipStore clusterMembership() {
        throw new UnsupportedOperationException("this store is not cluster-capable");
    }

    /**
     * Ends every store transaction the process {@code processId} left open, and answers how many it ended: what
     * a process that went away halfway through a write still holds at the store, let go as soon as whoever is
     * left knows the process has gone rather than whenever the store gives up on it. A store that leaves no
     * transaction open ends none.
     */
    default int endTransactionsLeftOpenBy(String processId) {
        return 0;
    }

    /**
     * The SRS change log: every change that entered a chain's per-table ring, so the changes outlive the
     * process that read them and a ring can be rebuilt where it left off.
     */
    SrsLogStore srsLog();

    default SrsManagementViews srsManagement() { return SrsManagementViews.UNAVAILABLE; }

    default java.util.Optional<java.util.List<SrsLogStore.Gap>> srsLogGaps(
            String sourceId, String captureId, String table, Long before, int limit) {
        return java.util.Optional.empty();
    }

    default java.util.Optional<SrsLogDetails> srsLogDetails(String sourceId, String captureId, String table, int days) {
        return java.util.Optional.empty();
    }

    /**
     * The side record of the columns a pipeline step works out for itself, keyed by pipeline and step.
     * Kept beside the artifact rather than inside it: a derived value inside the canonical bytes would
     * make a pipeline nobody edited read as edited the moment the derivation changed.
     */
    DerivedSchemaStore derivedSchemas();

    default DraftModelStore draftModels() {
        throw new UnsupportedOperationException("draft model snapshots unavailable");
    }

    /** The editor-only canvas layout store; it never changes a Pipeline artifact's content hash. */
    PipelineLayoutStore layouts();

    /** Durable Pipeline authoring drafts; runtime and CLI never read this store. */
    default PipelineDraftStore drafts() {
        throw new UnsupportedOperationException("pipeline draft store is not configured");
    }

    /**
     * The cold layer under a stateful operator: one opaque state document per key, within a namespace.
     * Read and written on the data path as keys are handled, never enumerated.
     */
    KeyedStateStore keyedState();

    /**
     * Where changes a stateful operator can never place in a document are kept, so that what was discarded
     * can be looked at rather than only counted. Written on the data path, read by whoever is looking.
     */
    NestDeadLetterStore nestDeadLetters();

    /**
     * Operator state routed by database. Store implementations with one physical target inherit a fixed
     * view; adapters that support per-operator placement override it.
     */
    default OperatorStateStores operatorStateStores() {
        return OperatorStateStores.fixed("default", keyedState(), nestDeadLetters());
    }
}
