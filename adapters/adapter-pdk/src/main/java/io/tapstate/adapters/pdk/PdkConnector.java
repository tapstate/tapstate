package io.tapstate.adapters.pdk;

import io.tapstate.core.catalog.ConnectorForm;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.common.JsonReader;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.codec.filter.TapCodecsFilterManager;
import io.tapdata.entity.conversion.impl.TargetTypesGeneratorImpl;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.type.TapRaw;
import io.tapdata.entity.conversion.impl.TableFieldTypesGeneratorImpl;
import io.tapdata.entity.mapping.DefaultExpressionMatchingMap;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.pdk.apis.TapConnector;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.spi.capture.SharedNotes;
import io.tapstate.spi.store.KeyedStateStore;
import io.tapstate.spi.store.RequiredNoteCarry;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.ConnectorCapabilities;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.spec.TapNodeSpecification;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * An opened, constructed connector plus its registered functions and a driving context — the shared
 * handle the read and write ports drive. Opening resolves the load-time, structural diagnoses into
 * coded connector-domain exceptions: an incompatible API level is refused (never downgraded), and a
 * missing / non-connector entry class and an un-instantiable connector each carry a code. The
 * per-operation drive (init / read / write / stop) and its own coded failures belong to the ports.
 *
 * <p>The connector is driven with its own class loader installed as the thread context loader, the way
 * a real connector reaches its isolated runtime. This handle leases the shared loader while in use.
 * For connectors with process-wide native state, the loader can stay open after its last handle closes.
 * Constructing a real connector bootstraps the PDK runtime through the host loader, so the host must carry it: the
 * assembly root does, so a real connector constructs here. A build whose host omits the runtime drives
 * only synthetic connectors that bind to the frozen contract alone.
 */
final class PdkConnector implements AutoCloseable {

    /** The runtime env key naming the host's deployment identity, which a connector's runtime reads. */
    private static final String DEPLOYMENT_IDENTITY_KEY = "app_type";

    /** Tapstate hosts connectors as a standalone, on-premise deployment (not a cloud tenant). */
    private static final String DEPLOYMENT_IDENTITY = "DAAS";

    /** A connector-driving action that may throw the connector's own {@code Throwable}. */
    interface Action<T> {
        T run() throws Throwable;
    }

    final PdkRuntimeModels runtimeModels = new PdkRuntimeModels();
    private final String connectorId;
    private final ConnectorClassLoader.SharedUse loaderUse;
    private final TapConnector connector;
    private final ConnectorFunctions functions;
    private final TapConnectorContext context;
    private final String stateNamespace;
    /** The pipeline this handle was opened for, or null for a drive that names none. */
    private final String pipelineId;
    private final long logStateGeneration;
    private final TapCodecsRegistry codecs;
    private final PdkValueConversions conversions;
    /** Volatile because the thread that stops an instance is rarely the thread that drove it. */
    private volatile boolean stopped;
    private final Runnable closeNotes;
    private final ConnectorTrustMaterial trust;
    private final Runnable driveGuard;
    private final String specification;
    private final boolean sharedMongoUpdateEvidence;
    private final String sharedArtifact;
    private final boolean verifiedMongoArtifact;
    private final boolean verifiedStopRetry;
    private PdkRuntimeDiagnostic runtimeDiagnostic;

    private PdkConnector(String connectorId, ConnectorClassLoader.SharedUse loaderUse, TapConnector connector,
                         ConnectorFunctions functions, TapConnectorContext context,
                         TapCodecsRegistry codecs, String stateNamespace, String pipelineId, long logStateGeneration,
                         Runnable closeNotes, Runnable driveGuard, ConnectorTrustMaterial trust,
                         String specification, boolean sharedMongoUpdateEvidence, boolean verifiedMongoArtifact, String sharedArtifact,
                         boolean verifiedStopRetry) {
        this.verifiedStopRetry = verifiedStopRetry;
        this.sharedArtifact = sharedArtifact;
        this.specification=specification;
        this.verifiedMongoArtifact = verifiedMongoArtifact;
        this.sharedMongoUpdateEvidence = sharedMongoUpdateEvidence;
        this.trust = trust;
        this.connectorId = connectorId;
        this.loaderUse = loaderUse;
        this.connector = connector;
        this.functions = functions;
        this.context = context;
        this.stateNamespace = stateNamespace;
        this.pipelineId = pipelineId;
        this.logStateGeneration = logStateGeneration;
        this.codecs = codecs;
        this.closeNotes = closeNotes;
        this.driveGuard = driveGuard;
        this.conversions = new PdkValueConversions(codecs);
    }

    /**
     * Loads, level-gates and constructs the connector named by {@code ref} for a drive that scopes
     * nothing it keeps for itself — the read-only drives, which live for a single call and so have no
     * later drive for anything they wrote to be read back by.
     */
    static PdkConnector open(String connectorId, ConnectorRef ref, Map<String, Object> settings) {
        return open(connectorId, ref, settings, null, null);
    }

    /**
     * Loads, level-gates and constructs the connector named by {@code ref}, returning a drivable
     * handle. Throws a coded connector-domain exception for the structural failures: an incompatible
     * API level, a missing / non-connector class, or an un-instantiable connector.
     *
     * <p>{@code node} is the pipeline node the drive is for, and null for a drive that names none. It
     * decides two things at once, which is why it is carried rather than derived away at the call: where
     * whatever this connector keeps for itself belongs, and which pipeline its own log lines are filed
     * against. Passing one and not the other would let a connector's notes and its words disagree about
     * whose run they belong to.
     */
    static PdkConnector open(String connectorId, ConnectorRef ref, Map<String, Object> settings,
                             PipelineNode node) {
        return open(connectorId, ref, settings, node, null);
    }

    /**
     * As above, with the store the connector's own notes are kept in. When a namespace and a store are
     * both present the notes outlive this handle and the next open of the same node reads them back;
     * with either missing they live and die with the handle, which is what the read-only drives get and
     * what every caller got before there was anywhere to put them.
     */
    static PdkConnector open(String connectorId, ConnectorRef ref, Map<String, Object> settings,
                             PipelineNode node, KeyedStateStore stateStore) {
        return open(connectorId, ref, settings, node, stateStore, null);
    }

    /** Physical notes are shared without changing the actual owner used for connector log attribution. */
    static PdkConnector open(String connectorId, ConnectorRef ref, Map<String, Object> settings,
                             PipelineNode node, KeyedStateStore stateStore, SharedNotes notes) {
        return open(connectorId, ref, settings, node, stateStore, notes, null);
    }

    /** The configured path captures all necessary note scopes before loading any plugin class. */
    static PdkConnector open(String connectorId, ConnectorRef ref, Map<String, Object> settings,
                             PipelineNode node, KeyedStateStore stateStore, SharedNotes notes,
                             ConnectorNoteScopes noteScopes) {
        return open(connectorId, ref, settings, node, stateStore, notes, noteScopes,
                PipelineNode.Purpose.CAPTURE);
    }

    // Success transfers trust material to the returned handle; the finally path closes every failed open.
    @SuppressWarnings("java:S2095")
    static PdkConnector open(String connectorId, ConnectorRef ref, Map<String, Object> settings,
                             PipelineNode node, KeyedStateStore stateStore, SharedNotes notes,
                             ConnectorNoteScopes noteScopes, PipelineNode.Purpose purpose) {
        return open(connectorId, ref, settings, node, stateStore, notes, noteScopes, purpose, false, null);
    }

    /** Opens a Pipeline read with an independent set of node values, even when that set is empty. */
    static PdkConnector openPipelineSource(String connectorId, ConnectorRef ref, Map<String, Object> settings,
            Map<String, Object> nodeSettings, PipelineNode node, KeyedStateStore stateStore, SharedNotes notes,
            ConnectorNoteScopes noteScopes) {
        return open(connectorId, ref, settings, node, stateStore, notes, noteScopes, PipelineNode.Purpose.CAPTURE,
                false, java.util.Objects.requireNonNull(nodeSettings, "nodeSettings"));
    }

    static PdkConnector openDefaultTest(String connectorId, ConnectorRef ref, Map<String,Object> settings) {
        return open(connectorId, ref, settings, null, null, null, null, PipelineNode.Purpose.CAPTURE, true, null);
    }

    private static PdkConnector open(String connectorId, ConnectorRef ref, Map<String,Object> settings,
            PipelineNode node, KeyedStateStore stateStore, SharedNotes notes, ConnectorNoteScopes noteScopes,
            PipelineNode.Purpose purpose, boolean strictDefaultTest, Map<String, Object> nodeSettings) {
        java.util.Objects.requireNonNull(purpose, "purpose");
        if (notes != null && purpose != PipelineNode.Purpose.CAPTURE) {
            throw new IllegalArgumentException("shared notes require capture purpose");
        }
        ensureDeploymentIdentity();
        // The contract's shared static log channel prints to standard output until somebody listens, and
        // the first connector opened is the earliest point at which anybody has.
        ConnectorLog.installSharedChannel();
        String stateNamespace = notes == null
                ? ConnectorStateNamespace.of(node, purpose) : ConnectorStateNamespace.ofShared(notes.sharedBy());
        List<String> carriedFrom = notes == null ? List.of()
                : notes.carriedFrom().stream().map(ConnectorStateNamespace::of).toList();
        String pipelineId = node == null ? null : node.pipelineId();
        gateApiLevel(connectorId, ref);
        java.util.concurrent.atomic.AtomicBoolean notesActive = new java.util.concurrent.atomic.AtomicBoolean(true);
        Runnable driveGuard = noteScopes == null ? () -> {} : () -> {
            if (!notesActive.get()) {
                throw new TapstateException(io.tapstate.spi.store.IoError.NOTE_SCOPE_UNAVAILABLE, Map.of(), null);
            }
            noteScopes.requireActive();
        };
        Map<String, Object> effectiveSettings = settings;
        Map<String, Object> pipelineNodeValues = null;
        io.tapdata.entity.utils.cache.KVMap<Object> configuredState = null;
        io.tapdata.entity.utils.cache.KVMap<Object> configuredGlobal = null;
        long logGeneration = noteScopes == null ? 0 : noteScopes.logStateGeneration();
        if (noteScopes != null) {
            if (stateNamespace == null) {
                throw new TapstateException(io.tapstate.spi.store.IoError.NOTE_SCOPE_UNAVAILABLE, Map.of(), null);
            }
            ConnectorNoteScopes captured = noteScopes.guardedBy(() -> {
                if (!notesActive.get()) {
                    throw new TapstateException(io.tapstate.spi.store.IoError.NOTE_SCOPE_UNAVAILABLE, Map.of(), null);
                }
            });
            var primary = captured.open(stateNamespace);
            var owner = primary.owner();
            if (owner.kind() == io.tapstate.spi.store.RequiredNoteOwner.Kind.PIPELINE
                    && owner.ownerId().equals(pipelineId)) {
                logGeneration = owner.stateGeneration();
            }
            var startup = notes != null && captured.batchSharedStartup() ? captured.store().sharedStartup(primary) : null;
            List<RequiredNoteCarry> prepared = startup != null ? startup.carries()
                    : notes == null ? List.of() : captured.store().carries(primary);
            boolean blocked = startup != null ? startup.blocked() : notes != null && captured.store().allCarryBlocked(primary);
            if (prepared.stream().anyMatch(carry -> !carry.shared().equals(primary))
                    || prepared.stream().map(carry -> carry.source().owner().namespace()).distinct().count() != prepared.size()
                    || (!blocked && carriedFrom.stream().anyMatch(namespace -> prepared.stream()
                            .noneMatch(carry -> carry.source().owner().namespace().equals(namespace))))) {
                throw new TapstateException(io.tapstate.spi.store.IoError.NOTE_SCOPE_UNAVAILABLE, Map.of(), null);
            }
            var earlier = blocked ? List.<io.tapstate.spi.store.RequiredNoteScope>of()
                    : prepared.stream().map(RequiredNoteCarry::source).toList();
            // Opening a connector must revalidate the fixed scope even after sink preflight.
            var origin = startup != null ? startup.origin() : captured.store().origin(primary);
            if (!ConnectorNoteOrigin.matches(origin, connectorId, ref.contentHash(), settings, nodeSettings)) {
                throw new TapstateException(io.tapstate.spi.store.IoError.NOTE_ORIGIN_MISMATCH, Map.of(), null);
            }
            var retained = ConnectorNoteOrigin.pipelineSettings(origin);
            effectiveSettings = retained == null ? ConnectorNoteOrigin.settings(origin) : retained.connection();
            pipelineNodeValues = retained == null ? null : retained.node();
            var global = captured.open(ConnectorStateNamespace.GLOBAL);
            configuredState = new ScopedDurableStateMap(captured.store(), primary, earlier, notes != null, captured::requireActive);
            configuredGlobal = new ScopedDurableStateMap(captured.store(), global, List.of(), false, captured::requireActive);
        }

        ConnectorClassLoader.SharedUse loaderUse;
        try {
            PdkJsonProvider.prepareRuntime();
            loaderUse = ref.acquireLoader();
        } catch (RuntimeException | LinkageError e) {
            if (strictDefaultTest) {
                if (e instanceof RuntimeException runtime) throw runtime;
                throw (LinkageError)e;
            }
            throw loadFailed(connectorId, e);
        }
        boolean opened = false;
        ConnectorTrustMaterial material = null;
        try {
            if (noteScopes == null && nodeSettings != null) {
                var resolved = pipelineSettings(connectorId, ref.spec(), effectiveSettings, nodeSettings);
                pipelineNodeValues = resolved.node();
                effectiveSettings = resolved.connection();
            }
            material = ConnectorTrustMaterial.open(connectorId, effectiveSettings);
            effectiveSettings = material.settings();
            driveGuard.run();
            Class<? extends TapConnector> connectorClass = loadConnectorClass(connectorId, loaderUse.loader(), ref.className(), strictDefaultTest);
            ClassLoader restore = Thread.currentThread().getContextClassLoader();
            TapConnector connector;
            ConnectorFunctions functions = new ConnectorFunctions();
            // Held, not discarded: the value codecs a connector registers here are the only place it
            // says how its own driver types become portable values, and every row it hands over is
            // read through them. A registry constructed inline at the call and dropped registers the
            // connector's answers into nothing.
            TapCodecsRegistry codecs = new TapCodecsRegistry();
            driveGuard.run();
            try {
                // Construct under the connector's own loader so any context-loader-based PDK lookup
                // resolves against the connector's classpath rather than the host.
                Thread.currentThread().setContextClassLoader(connectorClass.getClassLoader());
                connector = connectorClass.getDeclaredConstructor().newInstance();
                connector.registerCapabilities(functions, codecs);
            } catch (ReflectiveOperationException | RuntimeException | LinkageError e) {
                if (strictDefaultTest) {
                    Throwable original = e instanceof java.lang.reflect.InvocationTargetException invocation ? invocation.getCause() : e;
                    if (original instanceof RuntimeException runtime) throw runtime;
                    if (original instanceof Error error) throw error;
                }
                // A connector that will not construct, register, or link (e.g. a missing bundled
                // dependency surfacing as NoClassDefFoundError, or a throwing static initializer) is a
                // diagnosable load failure, not a bare crash. A VM error (out of memory) is not a
                // LinkageError and still crashes bare.
                throw loadFailed(connectorId, e);
            } finally {
                Thread.currentThread().setContextClassLoader(restore);
            }
            // The connector reads its own database-type-to-PDK-type mapping off the specification it is
            // driven with, and the host reads the same one to fill a discovered field's type. Put on the
            // specification, there is one of it: kept beside it instead, the two feed from one parse today
            // and drift the first time either grows a second source.
            TapNodeSpecification specification = new TapNodeSpecification();
            specification.setDataTypesMap(dataTypesFrom(ref.spec()));
            Map<String, Object> config = ConfigTypeCoercion.coerce(connectorId, ref.spec(), effectiveSettings);
            TapConnectorContext context = new TapConnectorContext(
                    specification, DataMap.create(config), pipelineNodeValues == null
                            ? nodeConfigFrom(ref.spec(), config) : DataMap.create(pipelineNodeValues),
                    new ConnectorLog(connectorId, pipelineId, logGeneration));
            // A connector reaches what it keeps for itself through the context's state maps during init,
            // discovery and the drive; the context leaves them null, so give it live ones or the first
            // touch NPEs. The map handed over here is the same reference for as long as this handle
            // lives: a connector may compare the map it was bound to against the one it is later handed
            // and refuse to run when they differ, and that expectation is nowhere in the signatures.
            context.setStateMap(configuredState != null ? configuredState : stateNamespace == null || stateStore == null
                    ? new InMemoryStateMap()
                    : new DurableStateMap(stateStore, stateNamespace, carriedFrom, notes != null));
            // The map the contract calls global is one the whole deployment shares, so it is the store
            // that makes it so: every member reads and writes the same namespace, and a write is visible
            // to the next reader wherever it runs. It is read through rather than loaded once on the way
            // up — a copy taken at startup stops being shared the moment another member writes, and the
            // store has no way to list a namespace precisely so that nothing is tempted to take one.
            // The node plays no part in the name: being tied to no node is the whole of what makes it
            // global, which is why this asks only whether there is somewhere to keep it.
            context.setGlobalStateMap(configuredGlobal != null ? configuredGlobal : stateStore == null
                    ? new InMemoryStateMap()
                    : new DurableStateMap(stateStore, ConnectorStateNamespace.GLOBAL));
            // A connector reads its capability alternatives off the context during the drive; the context
            // leaves them null, so install a context. Sink writers select declared DML alternatives
            // on the actual drive thread; other operations retain the connector's defaults.
            context.setConnectorCapabilities(ConnectorCapabilities.create());
            PdkConnector result = new PdkConnector(
                    connectorId, loaderUse, connector, functions, context, codecs, stateNamespace, pipelineId, logGeneration,
                    () -> notesActive.set(false), driveGuard, material, ref.spec(),
                    notes != null && MongoUpdateEvidence.usesMongoEvents(connectorId, ref),
                    MongoUpdateEvidence.isVerifiedArtifact(connectorId, ref), notes == null ? null : ref.contentHash(),
                    ref.verifiedStopRetry(connectorClass, config));
            result.runtimeDiagnostic = PdkRuntimeDiagnostic.bind(connectorId, ref, settings, node, purpose, connector.getClass().getClassLoader());
            try {
                result.requireActive();
            } catch (RuntimeException | Error failure) {
                result.stopQuietly();
                result.close();
                throw failure;
            }
            opened = true;
            return result;
        } finally {
            // Release the loader on every failure path — a coded load/class error, an escaping VM error,
            // anything. Other handles keep their own leases.
            if (!opened) {
                notesActive.set(false);
                loaderUse.close();
                if (material != null) material.close();
            }
        }
    }

    String sharedArtifact() { return sharedArtifact; }

    boolean sharedMongoUpdateEvidence() {
        return sharedMongoUpdateEvidence;
    }

    boolean verifiedMongoArtifact() {
        return verifiedMongoArtifact;
    }

    /**
     * Declares the host's deployment identity to the PDK runtime before any connector is driven. A real
     * connector's runtime reads {@code app_type} to choose its on-premise vs cloud behaviour and crashes
     * constructing its writer when it finds it blank; a synthetic connector never reads it. The host
     * declares itself a standalone deployment, set once and only when neither an environment variable nor a
     * system property already chose one, so an operator override (or a cloud host) stands. The runtime reads
     * an environment variable ahead of the property, so a set property is only consulted when no variable is
     * present, exactly as this gap-fill assumes.
     */
    private static void ensureDeploymentIdentity() {
        if (System.getenv(DEPLOYMENT_IDENTITY_KEY) == null
                && System.getProperty(DEPLOYMENT_IDENTITY_KEY) == null) {
            System.setProperty(DEPLOYMENT_IDENTITY_KEY, DEPLOYMENT_IDENTITY);
        }
    }

    private static void gateApiLevel(String connectorId, ConnectorRef ref) {
        LevelResolution level = PdkLevelResolver.resolve(ref.pdkApiVersion(), ref.requiredLevel());
        // A switch expression so a new outcome fails to compile here rather than falling through to
        // loadable — this gate is the one place an unrecognized level must never silently pass.
        TapstateException refusal = switch (level.outcome()) {
            case INCOMPATIBLE -> new TapstateException(ConnectorError.API_LEVEL_INCOMPATIBLE,
                    Map.of("connector", connectorId, "required", level.requiredLevel(), "provided", level.engineLevel()),
                    null);
            // The version resolves to no row: a Tapstate-side registry gap, refused with a code that names
            // the version rather than the bare crash the strict level lookup would raise. resolve() only
            // returns this when a version was declared, so ref.pdkApiVersion() is present to name.
            case UNKNOWN_VERSION -> new TapstateException(ConnectorError.API_LEVEL_UNKNOWN,
                    Map.of("connector", connectorId, "version", ref.pdkApiVersion()),
                    null);
            // Loadable: the declared requirement fits, or nothing was declared to judge against.
            case COMPATIBLE, UNDECLARED -> null;
        };
        if (refusal != null) {
            throw refusal;
        }
    }

    private static Class<? extends TapConnector> loadConnectorClass(
            String connectorId, ConnectorClassLoader loader, String className, boolean strictDefaultTest) {
        try {
            return loader.loadConnectorClass(className);
        } catch (ClassNotFoundException | IllegalStateException e) {
            if (strictDefaultTest && e instanceof IllegalStateException programmer) throw programmer;
            throw new TapstateException(ConnectorError.CLASS_NOT_FOUND,
                    Map.of("connector", connectorId, "class", className), e);
        } catch (LinkageError e) {
            if (strictDefaultTest) throw e;
            // The class is present but does not link (a missing referenced type): a load failure, not
            // an absent class.
            throw loadFailed(connectorId, e);
        }
    }

    private static TapstateException loadFailed(String connectorId, Throwable cause) {
        return new TapstateException(ConnectorError.LOAD_FAILED, Map.of("connector", connectorId), cause);
    }

    String connectorId() {
        return connectorId;
    }

    /**
     * Where whatever this connector keeps for itself belongs, or null when the drive names no node.
     * Derived from the pipeline node that opened it, so the full load and the change tail of one run
     * answer with the same name while two pipelines reading the same database answer with different
     * ones. What is filed under it is the state maps handed to the context above.
     */
    String stateNamespace() {
        return stateNamespace;
    }

    TapConnector connector() {
        return connector;
    }

    /** The value codecs this connector registered when it was opened; empty when it registered none. */
    TapCodecsRegistry codecs() {
        return codecs;
    }

    /** Immutable conversion managers share this connector's codec registry and lifecycle. */
    PdkValueConversions conversions() {
        return conversions;
    }

    ConnectorFunctions functions() {
        return functions;
    }

    /**
     * Fills each field's PDK type ({@code tapType}) from its declared database type using the connector's
     * {@code dataTypes} mapping. A connector's read builds on the field's tapType - a mysql snapshot reads
     * its date columns by it - and a discovered field carries only its database type string until this
     * runs. A connector with no spec, or none declaring dataTypes, leaves the fields as discovered.
     */
    void fillFieldTypes(TapTable table) {
        DefaultExpressionMatchingMap dataTypesMap = context.getSpecification().getDataTypesMap();
        if (dataTypesMap == null || table.getNameFieldMap() == null) {
            return;
        }
        new TableFieldTypesGeneratorImpl().autoFill(table.getNameFieldMap(), dataTypesMap);
    }

    /** Converts inferred portable types through the target connector's own declared type mapping. */
    void resolveTargetTypes(TapTable table) {
        DefaultExpressionMatchingMap dataTypes = context.getSpecification().getDataTypesMap();
        LinkedHashMap<String, TapField> inferred = new LinkedHashMap<>();
        for (TapField field : table.getNameFieldMap().values()) {
            if (field.getTapType() != null) {
                inferred.put(field.getName(), field);
            } else if (dataTypes != null && field.getDataType() != null) {
                new TableFieldTypesGeneratorImpl().autoFill(field, dataTypes);
            }
            if (field.getTapType() == null) {
                field.tapType(new TapRaw());
            }
        }
        if (!inferred.isEmpty() && dataTypes != null) {
            var converted = new TargetTypesGeneratorImpl().convert(
                    inferred, dataTypes, new TapCodecsFilterManager(codecs));
            if (converted == null || converted.getData() == null) {
                throw new IllegalStateException("target type conversion returned no fields for table " + table.getId());
            }
            converted.getData().forEach(table.getNameFieldMap()::put);
        }
    }

    /**
     * The node config to hand the connector: every setting the connector's own spec declares under its
     * {@link ConnectorForm#NODE node form}.
     *
     * <p>A connector reads a setting that form declares off this map and nowhere else, so a host that
     * hands over none of them silences every one of them, whatever the workspace wrote. The host
     * authors one settings map, and the connector's own spec is what says which part of it belongs to
     * the node — a MongoDB source reads its before-image behaviour from one such setting, and without
     * it a delete carries the document key alone.
     *
     * <p>A projection of the authored settings rather than a split of them: a name can be declared in
     * both forms, and the connection config stays the whole authored map as it has always been, so
     * nothing a connector reads today stops arriving.
     *
     * <p>Never null, even when it stays empty — a connector that reads its node config without first
     * checking for one crashes bare on a null, while an empty map answers every question it asks with
     * the same "not set" a missing field would.
     */
    private static DataMap nodeConfigFrom(String spec, Map<String, Object> settings) {
        DataMap nodeConfig = DataMap.create();
        if (settings == null || settings.isEmpty()) {
            return nodeConfig;
        }
        Map<String, Map<?, ?>> declared = spec != null && JsonReader.parse(spec) instanceof Map<?, ?> root
                ? ConnectorForm.NODE.itemsIn(root) : Map.of();
        settings.forEach((name, value) -> {
            if (declared.containsKey(name)) {
                nodeConfig.put(name, value);
            }
        });
        return nodeConfig;
    }

    // These connector beans require Integer for explicit node values stored as JSON numbers.
    private static final Map<String, Set<String>> INTEGER_PIPELINE_SETTINGS = Map.of(
            "postgres", Set.of("maxSplit", "batchReadThreadSize", "maximumQueueSize", "keepWalHours",
                    "walPageCacheCapacity", "walSpillThreshold", "walLookbackSegments"),
            "oracle", Set.of("maxSplit", "batchReadThreadSize", "fetchSize", "pollingInterval",
                    "transactionAliveMinutes", "fzsSocketTimeout", "fzsFileAliveMinutes"),
            "mysql", Set.of("maxSplit", "batchReadThreadSize", "maximumQueueSize"));

    record PipelineSettings(Map<String, Object> connection, Map<String, Object> node) {}

    private static final String SOURCE_PRE_IMAGE = "preImage";

    static PipelineSettings pipelineSettings(String connectorId, String spec, Map<String, Object> settings,
            Map<String, Object> nodeSettings) {
        var forms = spec != null && JsonReader.parse(spec) instanceof Map<?, ?> root ? root : Map.of();
        var declaredNodes = ConnectorForm.NODE.itemsIn(forms);
        var declaredConnection = ConnectorForm.CONNECTION.itemsIn(forms);
        var connection = new LinkedHashMap<>(settings);
        var selected = new LinkedHashMap<String, Object>();
        for (var entry : declaredNodes.entrySet()) {
            String name = entry.getKey();
            if (!declaredConnection.containsKey(name)) connection.remove(name);
            if (nodeSettings.containsKey(name)) {
                selected.put(name, nodeSettings.get(name));
            } else if (SOURCE_PRE_IMAGE.equals(name) && "boolean".equals(entry.getValue().get("type"))
                    && settings.get(name) instanceof Boolean savedPreImage) {
                selected.put(name, savedPreImage);
            }
        }
        var effectiveNode = pipelineValueTypes(connectorId, spec, selected);
        // Some PDK connectors load their node parameters from the connection bean as well.
        connection.putAll(effectiveNode);
        return new PipelineSettings(ConfigTypeCoercion.coerce(connectorId, spec, connection), effectiveNode);
    }

    private static Map<String, Object> pipelineValueTypes(String connectorId, String spec, Map<String, Object> settings) {
        var coerced = ConfigTypeCoercion.coerce(connectorId, spec, settings);
        var integerFields = INTEGER_PIPELINE_SETTINGS.get(connectorId);
        if (integerFields == null) return coerced;
        var typed = new LinkedHashMap<>(coerced);
        for (String field : integerFields) {
            if (typed.get(field) instanceof Number number && !(number instanceof Integer)) {
                try {
                    typed.put(field, new java.math.BigDecimal(number.toString()).intValueExact());
                } catch (NumberFormatException | ArithmeticException invalid) {
                    throw new TapstateException(ConnectorError.CONFIG_TYPE_MISMATCH,
                            Map.of("connector", connectorId, "field", field, "expected", "integer", "value", number), null);
                }
            }
        }
        return typed;
    }

    /**
     * Builds the connector's database-type-to-PDK-type mapping from its spec's {@code dataTypes} object,
     * or null when the spec is absent or declares none. Runs on the host with the host's json reader over
     * the raw spec text, not under the connector loader.
     */
    private static DefaultExpressionMatchingMap dataTypesFrom(String spec) {
        if (spec == null || !(JsonReader.parse(spec) instanceof Map<?, ?> root)
                || !(root.get("dataTypes") instanceof Map<?, ?> dataTypes)) {
            return null;
        }
        Map<String, DataMap> byExpression = new LinkedHashMap<>();
        for (Map.Entry<?, ?> entry : dataTypes.entrySet()) {
            if (entry.getKey() instanceof String expression && entry.getValue() instanceof Map<?, ?> config) {
                @SuppressWarnings("unchecked")
                Map<String, Object> configMap = (Map<String, Object>) config;
                byExpression.put(expression, DataMap.create(configMap));
            }
        }
        return byExpression.isEmpty() ? null : new DefaultExpressionMatchingMap(byExpression);
    }

    TapConnectorContext context() {
        return context;
    }

    Map<String, String> replicaAlternatives() {
        return PdkWritePolicies.replica(connectorId, specification);
    }

    Map<String,String> writeAlternatives(io.tapstate.spi.sink.WriteMode mode) {
        return PdkWritePolicies.select(connectorId,specification,mode);
    }

    /**
     * Runs {@code action} with the connector's own loader installed as the thread context loader, and
     * with this handle's pipeline named for as long as it runs.
     *
     * <p>The attribution is here rather than at each drive because this is the one seam every drive goes
     * through, and because what it covers is not only the connector's own calls: the libraries a
     * connector brings with it log through the host's facade too, on whatever thread is running the
     * drive, and those lines are as much part of why a run is stuck as anything the connector says
     * itself. Both the loader and the attribution are handed back afterwards -- the threads this runs on
     * are shared and outlive the drive.
     */
    void requireActive() {
        driveGuard.run();
    }

    boolean permanentReadDenial(io.tapdata.pdk.apis.functions.PDKMethod method, Throwable failure) {
        return runtimeDiagnostic != null && runtimeDiagnostic.permanentReadDenial(method, failure);
    }

    record CapturedReadFailure(Throwable original, io.tapstate.core.common.FailureFact fact, int suppressedCount) {}

    CapturedReadFailure captureReadFailure(Throwable original, Throwable reported) {
        int suppressed = original.getSuppressed().length;
        return new CapturedReadFailure(original, failureFact(reported), suppressed);
    }

    io.tapstate.core.common.FailureFact finishReadFailure(CapturedReadFailure captured) {
        var fact = captured.fact();
        if (captured.original().getSuppressed().length <= captured.suppressedCount()) return fact;
        var latest = failureFact(fact.cause()).diagnostic();
        var diagnostic = new java.util.LinkedHashMap<>(fact.diagnostic());
        if (captured.original() == fact.cause()) {
            copyRetryStack(diagnostic, latest);
        } else if (diagnostic.get("cause") instanceof Map<?, ?> first && latest.get("cause") instanceof Map<?, ?> last) {
            var original = new java.util.LinkedHashMap<>(io.tapstate.core.common.DiagnosticProjection.read(first));
            copyRetryStack(original, last);
            diagnostic.put("cause", original);
        }
        return new io.tapstate.core.common.FailureFact(fact.cause(), diagnostic, fact.publicFailure());
    }

    private static void copyRetryStack(Map<String, Object> diagnostic, Map<?, ?> latest) {
        // A retry hook can add suppressed details after the source facts have been captured.
        if (latest.get("stackTrace") instanceof String stack) diagnostic.put("stackTrace", stack);
        if (Boolean.TRUE.equals(latest.get("truncated"))) diagnostic.put("truncated", true);
    }

    io.tapstate.core.common.FailureFact failureFact(Throwable failure) {
        return runtimeDiagnostic == null ? io.tapstate.core.common.FailureFact.unavailable(failure)
                : runtimeDiagnostic.failureFact(failure);
    }

    Map<String, Object> diagnostic(Throwable failure) {
        return runtimeDiagnostic == null ? Map.of() : runtimeDiagnostic.capture(failure);
    }

    <T> T underLoader(Action<T> action) throws Throwable {
        requireActive();
        return underLoaderForCleanup(action);
    }

    private <T> T underLoaderForCleanup(Action<T> action) throws Throwable {
        ClassLoader restore = Thread.currentThread().getContextClassLoader();
        var previous = pipelineId == null ? null : ConnectorAttribution.claim(pipelineId, logStateGeneration);
        try {
            Thread.currentThread().setContextClassLoader(connector.getClass().getClassLoader());
            return action.run();
        } finally {
            Thread.currentThread().setContextClassLoader(restore);
            if (previous != null) {
                previous.close();
            }
        }
    }

    /** Revokes host-owned drive and note access before potentially blocking plugin cleanup. */
    void cancelDrive() {
        stopped = true;
        closeNotes.run();
    }

    /** Stops the connector, swallowing failures — used on the cleanup path where the real error already won. */
    void stopQuietly() {
        try {
            stopForCleanup();
        } catch (Throwable ignore) {
            // best-effort cleanup: a stop failure must not mask the outcome that is already being returned or thrown
        }
    }

    /** Recovery cannot treat a plugin stop failure as proof that its original source resources ended. */
    void stopForCleanup() throws Throwable {
        stopForCleanup(ignored -> {});
    }

    void stopForCleanup(java.util.function.Consumer<Throwable> onRetryableFailure) throws Throwable {
        stopped = true;
        try {
            underLoaderForCleanup(() -> {
                try {
                    connector.stop(context);
                } catch (Exception | LinkageError failure) {
                    if (verifiedStopRetry) onRetryableFailure.accept(failure);
                    throw failure;
                }
                return null;
            });
        } catch (Throwable failure) {
            loaderUse.keep();
            throw failure;
        }
    }

    /**
     * Whether this connector would still consider itself running, as judged from the two facts the
     * host owns: that it has not been stopped, and that the thread driving it has not been interrupted.
     *
     * <p>Those are the same two facts a connector reads to answer the question for itself — a running
     * read asks between batches and abandons quietly when either has changed — but that answer is not
     * on the frozen interface and cannot be asked for. Reconstructing it here reaches the same
     * judgement without reflecting into a connector's own class, and stays true of every connector
     * rather than of one.
     *
     * <p>Only meaningful on the thread that drove the read: the interrupt half is that thread's.
     */
    boolean isAlive() {
        return !stopped && !Thread.currentThread().isInterrupted();
    }

    @Override
    public void close() {
        try {
            runtimeModels.close();
            closeNotes.run();
            trust.close();
        } finally {
            loaderUse.close();
        }
    }

    void closeDefaultTest() {
        close();
    }
}
