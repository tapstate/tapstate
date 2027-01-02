package io.tapstate.adapters.pdk;

import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.ConnectionConfig;
import io.tapstate.spi.store.SchemaDiscoverer;
import io.tapstate.core.common.TapstateType;
import io.tapdata.entity.schema.type.TapType;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceIndex;
import io.tapstate.spi.store.SourceModel;
import io.tapstate.spi.store.SourceTable;
import io.tapdata.entity.schema.TapIndex;
import io.tapdata.entity.schema.TapIndexField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.pdk.apis.functions.connector.source.BatchCountFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * The PDK implementation of the schema-discovery port: it provisions a connector, refuses it with a
 * code if it will not load or its declared API level is incompatible, drives the connector's frozen
 * {@code discoverSchema} to enumerate the source's streams, and normalizes each PDK table into a
 * {@link SourceTable} — its fields, primary key and indexes. The connector is inited once for the
 * discovery and stopped afterwards; the PDK types stay inside this class and neither the port nor the
 * model carries any of them.
 *
 * <p>A connector that throws out of {@code discoverSchema} could not complete discovery — a coded
 * connector-domain failure, distinct from an empty source. A field carries both the type the connector
 * reported it with, verbatim, and that type resolved onto the tapstate type namespace — resolved here,
 * because the connector's own declarations are what resolves it and they are unreachable once it closes.
 * An un-loadable or level-incompatible connector is refused up front by the shared open path, never
 * downgraded into an empty model.
 */
public final class PdkSchemaDiscoverer implements SchemaDiscoverer {

    /**
     * How long the counting phase of one discovery may run for. Discovery is a synchronous verb its
     * callers give a fixed window — thirty seconds on the shipped clients — and the schema is what the
     * window is for; counting is a measurement taken alongside it. This leaves the larger part of that
     * window to discovery itself, which is what the caller is actually waiting on.
     */
    public static final Duration DEFAULT_COUNT_BUDGET = Duration.ofSeconds(10);

    private final ConnectorProvisioner provisioner;
    private final Duration countBudget;

    public PdkSchemaDiscoverer(ConnectorProvisioner provisioner) {
        this(provisioner, DEFAULT_COUNT_BUDGET);
    }

    public PdkSchemaDiscoverer(ConnectorProvisioner provisioner, Duration countBudget) {
        this.provisioner = provisioner;
        this.countBudget = requirePositive(countBudget);
    }

    /**
     * A budget that reaches no table at all is a wiring fault, not a configuration meaning "do not
     * count": it would read as configured while every table came back uncounted with nothing saying why.
     */
    private static Duration requirePositive(Duration countBudget) {
        Objects.requireNonNull(countBudget, "countBudget");
        if (countBudget.isZero() || countBudget.isNegative()) {
            throw new IllegalArgumentException("countBudget must be positive");
        }
        return countBudget;
    }

    private static final Logger LOG = LoggerFactory.getLogger(PdkSchemaDiscoverer.class);

    @Override
    public SourceModel discover(ConnectionConfig config) {
        return discover(config,true);
    }

    @Override public Observation discoverWithArtifact(ConnectionConfig config) {
        var artifact = provisioner.resolve(config.connectorId());
        var versions = new java.util.HashMap<String,String>();
        var model = discover(config.id(), PdkConnector.open(config.connectorId(), artifact, config.settings()), true, tables -> {
            if (artifact.contentHash() == null || tables.size() > 8192) return;
            for (var table : tables) {
                try {
                    versions.put(table.getId(), PdkValidationModelVersion.structuralScopeVersion(table, artifact));
                } catch (TapstateException unavailable) {
                    // A model outside the validation profile is still usable for authoring.
                    if (!(unavailable.code() instanceof io.tapstate.core.validation.ValidationError)) throw unavailable;
                }
            }
        });
        return new Observation(model, artifact.contentHash(), versions);
    }

    /** Explicit recovery preflight reads structure without starting potentially expensive row counts. */
    public SourceModel discoverStructure(ConnectionConfig config) { return discover(config,false); }

    public SourceModel discoverPipelineStructure(ConnectionConfig config) {
        return discover(config.id(), PdkConnector.openPipelineSource(config.connectorId(),
                provisioner.resolve(config.connectorId()), config.settings(), config.nodeConfig(),
                null, null, null, null), false);
    }

    private SourceModel discover(ConnectionConfig config, boolean countRows) {
        return discover(config.id(), PdkConnector.open(config.connectorId(),
                provisioner.resolve(config.connectorId()), config.settings()), countRows);
    }

    private SourceModel discover(String source, PdkConnector connector, boolean countRows) {
        return discover(source, connector, countRows, ignored -> {});
    }

    private SourceModel discover(String source, PdkConnector connector, boolean countRows,
            java.util.function.Consumer<List<TapTable>> observe) {
        try {
            List<TapTable> tables = drive(connector);
            observe.accept(tables);
            return entered(source, toSourceModel(tables, countRows ? counts(connector, tables) : Map.of(), null,
                    PdkIdentityIndexes.isMysql(connector.connectorId(), connector.connector().getClass().getName())));
        } finally {
            connector.stopQuietly();
            connector.close();
        }
    }

    /**
     * How many rows each discovered table holds, for the tables the connector will answer for. Counting
     * is a capability of its own, separate from discovering: a connector registering no count function
     * contributes no counts at all, and one whose count fails contributes none for that table.
     *
     * <p>A failure here never reaches the caller as a failure. The schema is what discovery was asked
     * for and the count is taken alongside it; refusing the schema because a number could not be
     * produced would take away what the author needs over what only sizes their state, and the reader
     * of a count already has to handle its absence — no connector is obliged to offer one. The failure
     * is logged rather than swallowed, so a count that never arrives can still be explained.
     *
     * <p>The phase is held to a wall-clock budget, checked before each table. A source wide enough, or
     * slow enough to count, would otherwise spend the window its caller gives the whole verb, and hand
     * the author a timeout where the schema they asked for should have been. What the budget bounds is
     * which counts are started, not how long one runs: the frozen connector API offers no way to cut a
     * count short, so the phase costs at most the budget plus one table's count. Tables past it are left
     * uncounted — the same absence an uncountable connector already produces — and the shortfall is
     * logged, so "why does this table have no count" still has an answer.
     */
    private Map<TapTable, Long> counts(PdkConnector connector, List<TapTable> tables) {
        BatchCountFunction count = connector.functions().getBatchCountFunction();
        if (count == null) {
            return Map.of();
        }
        Map<TapTable, Long> counted = new IdentityHashMap<>();
        try {
            connector.underLoader(() -> {
                long deadline = System.nanoTime() + countBudget.toNanos();
                for (int i = 0; i < tables.size(); i++) {
                    if (System.nanoTime() - deadline >= 0) {
                        LOG.warn("connector {} spent its {} count budget, leaving {} of {} tables uncounted",
                                connector.connectorId(), countBudget, tables.size() - i, tables.size());
                        break;
                    }
                    TapTable table = tables.get(i);
                    try {
                        counted.put(table, count.count(connector.context(), table));
                    } catch (Throwable t) {
                        // Per table, so one source refusing to be counted does not cost the rest theirs.
                        LOG.warn("connector {} could not count table {} ({})",
                                connector.connectorId(), table.getId(), failureType(t));
                    }
                }
                return null;
            });
        } catch (Throwable t) {
            LOG.warn("connector {} could not be asked to count ({})",
                    connector.connectorId(), failureType(t));
        }
        return counted;
    }

    private static String failureType(Throwable failure) {
        return failure.getClass().getSimpleName();
    }

    /**
     * Inits the connector once and drives its discoverSchema over every stream (an empty stream list =
     * all), collecting the reported tables. A connector that throws out of discovery could not complete
     * it — a coded connector-domain failure.
     */
    private static List<TapTable> drive(PdkConnector connector) {
        try {
            return connector.underLoader(() -> {
                connector.connector().init(connector.context());
                List<TapTable> tables = new ArrayList<>();
                connector.connector().discoverSchema(connector.context(), List.of(), Integer.MAX_VALUE, tables::addAll);
                // Resolving a column's type is the connector's own job, off its own declarations, so it
                // happens here while the connector is still open - never after the model has left.
                tables.forEach(connector::fillFieldTypes);
                return tables;
            });
        } catch (TapstateException e) {
            throw e;
        } catch (Throwable t) {
            if (PdkConnectionTester.authenticationRejected(t)) {
                throw new TapstateException(ConnectorError.DISCOVERY_AUTHENTICATION_REJECTED,
                        Map.of("connector", connector.connectorId()), t);
            }
            if (connectionSelectionTimedOut(t)) {
                throw new TapstateException(ConnectorError.DISCOVERY_CONNECTION_TIMEOUT,
                        Map.of("connector", connector.connectorId()), t);
            }
            throw new TapstateException(ConnectorError.DISCOVER_FAILED,
                    Map.of("connector", connector.connectorId(), "detail", detail(t)), t);
        }
    }

    private static boolean connectionSelectionTimedOut(Throwable failure) {
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Throwable cause = failure; cause != null && seen.size() < 32 && seen.add(cause); cause = cause.getCause()) {
            Class<?> actual = cause.getClass();
            ClassLoader loader = actual.getClassLoader();
            if (loader == null) continue;
            try {
                // A connector can carry its own driver. Resolve its exact timeout type without initialization.
                if (actual == Class.forName("com.mongodb.MongoTimeoutException", false, loader)) return true;
            } catch (ClassNotFoundException | LinkageError | SecurityException unavailable) {
                // A different driver or a partially available connector cannot identify this cause.
            }
        }
        return false;
    }

    /** Normalizes the actual open session's metadata without launching a separate discovery or count. */
    static SourceModel structuralModel(List<TapTable> tables) {
        return toSourceModel(tables, Map.of(), null, false);
    }

    /**
     * The same metadata as a source's tables are known once they have entered: a column carrying the
     * reserved field name is under its new name, in the fields, the key and the indexes. This is the
     * model a capture compares with the one discovery stored, so both sides of that comparison are
     * read the same way. {@link #structuralModel} stays in the connector's own names, for a read that
     * talks to a connector on either side of a pipeline.
     */
    static SourceModel enteredModel(String source, List<TapTable> tables) {
        return entered(source, toSourceModel(tables, Map.of(), null, false));
    }

    private static SourceModel entered(String source, SourceModel model) {
        List<SourceTable> tables = new ArrayList<>(model.tables().size());
        for (SourceTable table : model.tables()) {
            tables.add(ReservedColumn.entered(source, table));
        }
        return new SourceModel(tables);
    }

    /** Validation interprets native types without changing the model retained by capture. */
    static SourceModel validationModel(List<TapTable> tables, String connectorClass) {
        return toSourceModel(tables, Map.of(), connectorClass, false);
    }

    private static SourceModel toSourceModel(List<TapTable> tables, Map<TapTable, Long> counts, String connectorClass,
            boolean mysqlIndexCoverage) {
        List<SourceTable> mapped = new ArrayList<>(tables.size());
        for (TapTable table : tables) {
            var primary = primaryKey(table);
            var indexes = indexes(table);
            var required = mysqlIndexCoverage ? requiredUniqueKeys(table, primary, indexes) : List.<List<String>>of();
            mapped.add(new SourceTable(table.getId(), fields(table, connectorClass), primary, indexes,
                    counts.get(table), required));
        }
        return new SourceModel(mapped);
    }

    /**
     * One discovered column, carrying what the connector declared, what that resolved to, and - where
     * nothing did - the mapping's own attribution rather than a restatement of it. This is the point at
     * which the connector is still open, and afterwards nobody can tell the several unknowns apart.
     */
    private static SourceField field(String name, String dataType, TapType declared, String connectorClass) {
        PdkTypeMapping.Resolved resolved = PdkTypeMapping.resolve(declared, dataType, connectorClass);
        return new SourceField(name, dataType, resolved.type(), resolved.unknownBecause(), PdkTypeMapping.numericType(declared), PdkTypeMapping.stringType(declared));
    }

    private static List<SourceField> fields(TapTable table, String connectorClass) {
        List<SourceField> fields = new ArrayList<>();
        if (table.getNameFieldMap() != null) {
            table.getNameFieldMap().forEach((name, field) ->
                    fields.add(field(name, field.getDataType(), field.getTapType(), connectorClass)));
        }
        return fields;
    }

    /** The primary-key column names in key order, as the table derives them from its fields. */
    private static List<String> primaryKey(TapTable table) {
        return new ArrayList<>(table.primaryKeys());
    }

    /** MySQL unique indexes cover the table; their nullable components can still repeat. */
    private static List<List<String>> requiredUniqueKeys(TapTable table, List<String> primary, List<SourceIndex> indexes) {
        if (table.getNameFieldMap() == null) return List.of();
        return indexes.stream().filter(SourceIndex::unique).map(SourceIndex::fields)
                .filter(key -> !key.isEmpty() && !key.equals(primary) && new java.util.HashSet<>(key).size() == key.size())
                .filter(key -> key.stream().allMatch(name -> {
                    var field = table.getNameFieldMap().get(name);
                    return !name.isBlank() && field != null && Boolean.FALSE.equals(field.getNullable());
                })).distinct().toList();
    }

    private static List<SourceIndex> indexes(TapTable table) {
        List<SourceIndex> indexes = new ArrayList<>();
        if (table.getIndexList() != null) {
            for (TapIndex index : table.getIndexList()) {
                List<String> named = indexFieldNames(index);
                // A part that named no column was dropped, so what is reported covers strictly fewer
                // columns than the database constrains. Uniqueness does not survive that: UNIQUE
                // (user_id, scene, (expr)) permits duplicate (user_id, scene) pairs, and reporting the
                // pair as unique would state a guarantee the database does not make - to a reader
                // choosing an upsert key on the strength of it.
                boolean whole = named.size() == parts(index);
                indexes.add(new SourceIndex(
                        index.getName(), named, whole && Boolean.TRUE.equals(index.getUnique())));
            }
        }
        return indexes;
    }

    /**
     * The columns an index names, skipping any part that names none.
     *
     * <p>Not every part of an index is a column. A functional index covers an expression over the row —
     * {@code UNIQUE KEY (user_id, scene, (ifnull(circle_type,'')))} — and the database reports no column
     * name for that part, because there is no column to name. Carrying the absent name into the model
     * fails the whole discovery, and it fails it for every table in the database rather than the one
     * holding the index, so a single ordinary index made an entire source unusable.
     *
     * <p>Skipping is right rather than merely safe: these names exist to say what a write could be
     * keyed by, and an expression is not something a row can be matched on. An index that mixes the two
     * keeps the columns it does name - but not its uniqueness, which the caller drops, since what is
     * left covers fewer columns than the constraint does.
     */
    private static List<String> indexFieldNames(TapIndex index) {
        List<String> names = new ArrayList<>();
        if (index.getIndexFields() != null) {
            for (TapIndexField field : index.getIndexFields()) {
                if (field != null && field.getName() != null) {
                    names.add(field.getName());
                }
            }
        }
        return names;
    }

    /** How many parts an index declares, named or not - what the kept names are measured against. */
    private static int parts(TapIndex index) {
        return index.getIndexFields() == null ? 0 : index.getIndexFields().size();
    }

    /**
     * A diagnosable one-liner for a connector's failure: the chain of causes, each named and carrying its
     * own message where it has one. A connector fault often surfaces as a wrapper with no message of its
     * own — an {@code ExceptionInInitializerError}, a reflective {@code InvocationTargetException} — and
     * reporting only that wrapper's class name buries the real fault. Walking the chain keeps the fault in
     * view. Bounded in length, and guarded against a self- or cycle-referential cause.
     */
    static String detail(Throwable t) {
        StringBuilder chain = new StringBuilder();
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Throwable each = t; each != null && seen.add(each) && chain.length() < 500; each = each.getCause()) {
            if (chain.length() > 0) {
                chain.append(" <- ");
            }
            chain.append(each.getClass().getSimpleName());
            String message = each.getMessage();
            if (message != null && !message.isBlank()) {
                chain.append(": ").append(message.strip());
            }
        }
        return chain.toString();
    }
}
