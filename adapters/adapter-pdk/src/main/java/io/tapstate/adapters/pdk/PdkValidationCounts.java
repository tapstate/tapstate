package io.tapstate.adapters.pdk;

import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.pdk.apis.entity.TapAdvanceFilter;
import io.tapdata.pdk.apis.entity.QueryOperator;
import io.tapstate.core.validation.ValidationPredicate;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.ValidationError;
import io.tapstate.core.validation.ValidationFailureLatch;
import io.tapstate.spi.store.ConnectionConfig;
import io.tapstate.spi.store.SourceModelComparison;
import io.tapstate.core.common.TapstateType;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Set;
import io.tapdata.entity.schema.TapIndex;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/**
 * Independent native scalar reads for an already admitted, fixed connection and artifact. The
 * reader uses the registered PDK count function in the connector's own connection context.
 * Construction is metadata-only. Call count on admitted blocking I/O and close on separate cleanup
 * I/O; neither method belongs on a cooperative processor or deadline thread. The caller reserves
 * connection and driver memory before count, retaining them through actual drain.
 */
public final class PdkValidationCounts implements AutoCloseable {
    public enum Operation { PARTITION_FILTER }

    /** A single comparison on an admitted non-null integer field. */
    public record Range(String field, ValidationPredicate.Operator operator, long value) {
        public Range {
            ValidationError.fieldName(field, "count.field");
            if (operator == ValidationPredicate.Operator.EQ || operator == ValidationPredicate.Operator.NE)
                throw invalid("range");
        }
        private QueryOperator condition() {
            return switch (operator) {
                case LT -> QueryOperator.lt(field, value);
                case LE -> QueryOperator.lte(field, value);
                case GT -> QueryOperator.gt(field, value);
                case GE -> QueryOperator.gte(field, value);
                default -> throw invalid("range");
            };
        }
    }

    public record Request(String table) {
        public Request {
            ValidationError.fieldName(table, "count.table");
            if (table.isBlank() || table.length() > 512) throw invalid("table");
        }
    }

    private final ConnectionConfig connection;
    private final ConnectorRef artifact;
    private final Request request;
    private final Runnable requireCurrent;
    private final java.util.function.Consumer<String> admitTable;
    private final Object state = new Object(), cleanup = new Object();
    private final ValidationFailureLatch failures = new ValidationFailureLatch();
    private final CompletableFuture<Void> exited = new CompletableFuture<>();
    // Publishes the original connector to cleanup; the cleanup monitor owns stop and release.
    @SuppressWarnings("java:S3077")
    private volatile PdkConnector connector;
    private boolean started, returned;
    private volatile boolean cancelled;

    public PdkValidationCounts(ConnectionConfig connection, ConnectorRef artifact, Request request, Runnable requireCurrent) {
        this(connection,artifact,request,requireCurrent,table->{});
    }

    /** Scope admission sees every native namespace and must be pure, bounded and nonblocking. */
    public PdkValidationCounts(ConnectionConfig connection,ConnectorRef artifact,Request request,Runnable requireCurrent,
            java.util.function.Consumer<String> admitTable){
        this.connection = Objects.requireNonNull(connection); this.artifact = Objects.requireNonNull(artifact);
        this.request = Objects.requireNonNull(request); this.requireCurrent = Objects.requireNonNull(requireCurrent);
        this.admitTable=Objects.requireNonNull(admitTable);
    }

    /** One original count attempt using the connector's native count contract. */
    public long count() { return attempt(false, false).count(); }
    /** Count all snapshot events from a fresh independent batch read, without reusing an offset. */
    public long countBatch() {
        return attempt(false, false, Set.of(), false, null, new BatchCount()).count();
    }

    public long countRange(Range range) {
        return attempt(false, false, Set.of(), false, Objects.requireNonNull(range), null).count();
    }

    /** An absent native count function leaves the scan on the PDK-ordered path. */
    public OptionalLong countIfSupported() {
        Long count = attempt(false, true).count();
        return count == null ? OptionalLong.empty() : OptionalLong.of(count);
    }

    /**
     * Independent metadata/capability inspection only: never invokes count, query or value discovery.
     * Method presence and native table enumeration are observations, not proof of a successful future
     * scalar read. The original handle still owns initialization/cleanup and may be attempted once.
     */
    public Operation inspect() { return attempt(true, false).operation(); }

    public record Capabilities(Operation nativeOperation,boolean batchRead,boolean advancedQuery) {
        public boolean hasRowReader() {return batchRead||advancedQuery;}
    }

    /** Inspect registered alternatives without starting a count, query or discovery of row values. */
    public Capabilities inspectCapabilities() {return attempt(true,true).capabilities();}

    public record Index(List<String> fields, boolean primary) {
        public Index { fields = List.copyOf(fields); }
    }
    public record TableFacts(Boolean present, List<Index> declaredKeys) {
        public TableFacts { declaredKeys = List.copyOf(declaredKeys); }
    }
    public record Inputs(boolean partitionCount, boolean batchCount, boolean batchRead, boolean advancedQuery,
                         boolean indexQuery, Map<String,TableFacts> tables) {
        public Inputs { tables = Map.copyOf(tables); }
    }
    /** One namespace enumeration and optional named-table index inspection. No value discovery or data reads. */
    public Inputs inspectInputs(Set<String> tables, boolean inspectIndexes) {
        if (tables.isEmpty() || tables.size() > 1024) throw invalid("selectedTables");
        tables.forEach(Request::new);
        return attempt(true,true,Set.copyOf(tables),inspectIndexes).inputs();
    }

    /** Direct counts retain strict existence checks including unselected rename conflicts. */
    public Inputs inspectRequiredTables(Set<String> tables) {
        if (tables.isEmpty() || tables.size() > 2048) throw invalid("selectedTables");
        tables.forEach(Request::new);
        return attempt(true,false,Set.copyOf(tables),false).inputs();
    }

    private record Outcome(Operation operation,Long count,Capabilities capabilities,Inputs inputs) {
        Outcome(Operation operation, Long count, Capabilities capabilities) { this(operation,count,capabilities,null); }
    }
    private Outcome attempt(boolean metadataOnly, boolean optional) {
        return attempt(metadataOnly, optional, Set.of(), false);
    }
    private Outcome attempt(boolean metadataOnly, boolean optional, Set<String> tables, boolean inspectIndexes) {
        return attempt(metadataOnly, optional, tables, inspectIndexes, null, null);
    }
    private Outcome attempt(boolean metadataOnly, boolean optional, Set<String> tables, boolean inspectIndexes, Range range, BatchCount batch) {
        synchronized (state) {
            if(cancelled)throw new TapstateException(ValidationError.READ_CANCELLED,Map.of("table",request.table()),null);
            if (started || returned) throw invalid("alreadyAttempted");
            started = true;
        }
        Outcome outcome=null;
        try {
            check();
            var opened = PdkConnector.open(connection.connectorId(), artifact, connection.settings());
            connector = opened;
            check();
            outcome=opened.underLoader(() -> {
                check(); opened.connector().init(opened.context()); check();
                // Preflight and unfiltered counts never discover value models.
                if (!tables.isEmpty()) return new Outcome(null,null,null,inputs(opened,tables,inspectIndexes,!optional));
                var table = new TapTable(request.table());
                if (batch != null) {
                    var read = opened.functions().getBatchReadFunction();
                    if (read == null) throw missing("batch-read");
                    var descriptor = batch.discovery.discover(opened);
                    opened.fillFieldTypes(descriptor);
                    opened.context().setTableMap(PdkCapturePort.tableMap(Map.of(request.table(), descriptor)));
                    check();
                    try { read.batchRead(opened.context(), descriptor, null, BatchCount.SIZE, batch::accept); }
                    finally { batch.seal(); }
                    check();
                    return new Outcome(null, batch.total, null);
                }
                if (metadataOnly) requireTable(opened);
                var function = opened.functions().getCountByPartitionFilterFunction();
                var operation=function==null?null:Operation.PARTITION_FILTER;
                if (metadataOnly) {
                    if(function==null&&!optional)throw missing("count-by-partition-filter");
                    check();
                    return new Outcome(operation,null,new Capabilities(operation,
                            opened.functions().getBatchReadFunction()!=null,
                            opened.functions().getQueryByAdvanceFilterFunction()!=null));
                }
                if(function==null){
                    if(optional)return new Outcome(null,null,null);
                    throw missing("count-by-partition-filter");
                }
                var filter = TapAdvanceFilter.create();
                if (range != null) {
                    requireRangeField(opened, range.field());
                    filter.op(range.condition());
                }
                long count = PdkValidationCounter.direct(request.table(),
                        () -> function.countByPartitionFilter(opened.context(), table, filter), this::check);
                check();
                return new Outcome(Operation.PARTITION_FILTER,count,null);
            });
        } catch (Throwable failed) {
            record(failed);
            if(failures.get() instanceof InterruptedException)Thread.currentThread().interrupt();
        } finally {
            // Preserve the body outcome, but a fatal cleanup error must dominate an ordinary error.
            boolean interrupted = Thread.interrupted();
            try { finish(); }
            catch (Throwable failed) { record(failed); }
            finally {
                synchronized (state) { returned = true; }
                var failed = failures.get();
                if (failed == null) exited.complete(null); else exited.completeExceptionally(failed);
                if (interrupted) Thread.currentThread().interrupt();
            }
        }
        if(failures.get()!=null)throw failure();
        return Objects.requireNonNull(outcome,"count outcome");
    }

    private Inputs inputs(PdkConnector opened, Set<String> selected, boolean inspectIndexes, boolean requireAll) throws Throwable {
        var functions = opened.functions();
        var enumerate = functions.getGetTableNamesFunction();
        if (requireAll && enumerate == null) throw missing("table-names");
        var indexes = functions.getQueryIndexesFunction();
        var names = new Names(selected);
        if (enumerate != null) {
            try { enumerate.tableNames(opened.context(),64,names::accept); }
            finally { names.seal(); }
        }
        var result = new HashMap<String,TableFacts>();
        long remaining = 512L * 1024;
        for (var name : selected.stream().sorted().toList()) {
            check();
            Boolean present = enumerate == null ? null : names.observed.contains(name);
            if (requireAll && !Boolean.TRUE.equals(present))
                throw new TapstateException(ValidationError.READ_PROTOCOL_VIOLATION, Map.of("table",name), null);
            var keys = new IndexBatch(remaining);
            if (inspectIndexes && indexes != null && Boolean.TRUE.equals(present)) {
                try { indexes.query(opened.context(), new TapTable(name), keys::accept); }
                finally { keys.seal(); }
            }
            remaining -= keys.bytes;
            result.put(name, new TableFacts(present, keys.result));
        }
        check();
        return new Inputs(functions.getCountByPartitionFilterFunction()!=null, functions.getBatchCountFunction()!=null,
                functions.getBatchReadFunction()!=null, functions.getQueryByAdvanceFilterFunction()!=null, indexes!=null, result);
    }

    private final class IndexBatch {
        private final long budget;
        private final List<Index> result = new ArrayList<>();
        private int seen;
        private long bytes;
        private boolean sealed;
        IndexBatch(long budget) { this.budget = budget; }
        synchronized void seal() { sealed = true; }
        synchronized void accept(List<TapIndex> batch) {
            try {
                check();
                if (sealed || batch == null) throw protocol();
                if (batch.size() > 128 - seen) throw indexLimit();
                seen += batch.size();
                for (var index : batch) {
                    check();
                    if (index == null) throw protocol();
                    boolean primary = Boolean.TRUE.equals(index.getPrimary());
                    if (!primary && !Boolean.TRUE.equals(index.getUnique())) continue;
                    var components = index.getIndexFields();
                    if (components == null || components.isEmpty()) continue;
                    if (components.size() > 32) throw indexLimit();
                    var fields = new ArrayList<String>();
                    for (var component : components) {
                        if (component == null || component.getName() == null || component.getName().isBlank()
                                || component.getName().length() > 512 || fields.contains(component.getName())) throw protocol();
                        bytes += 128L + 2L * component.getName().length();
                        if (bytes > budget) throw indexLimit();
                        fields.add(component.getName());
                    }
                    result.add(new Index(fields, primary));
                }
            } catch (RuntimeException | Error failed) { record(failed); throw failed; }
        }
        private TapstateException indexLimit() {
            return new TapstateException(ValidationError.VALUE_LIMIT_EXCEEDED,Map.of("limit","validation.indexMetadata"),null);
        }
    }

    /** Actual host invocation exit, including cleanup. This does not certify opaque plugin threads. */
    public CompletionStage<Void> callExited() { return exited.minimalCompletionStage(); }

    /** Successful cleanup plus actual invocation exit, not just a cancellation request. */
    public boolean drained() { synchronized (state) { return returned && connector == null; } }

    /** Idempotent retryable cleanup; cancellation during initialization is stopped again on return. */
    @Override public void close() {
        cancelled = true;
        boolean interrupted = Thread.interrupted();
        boolean noCall = false;
        try {
            synchronized (cleanup) {
                var current = connector;
                if (current != null) current.stopForCleanup();
                synchronized (state) {
                    if (!started) { returned = true; noCall = true; }
                    if (returned && current != null) { current.close(); connector = null; }
                }
            }
        } catch (Throwable failed) { record(failed); throw failure(); }
        finally { if (interrupted) Thread.currentThread().interrupt(); }
        // Completion callbacks can synchronously arrange cleanup/observation on another executor.
        if (noCall) exited.complete(null);
    }

    private void finish() throws Throwable {
        synchronized (cleanup) {
            var current = connector;
            if (current == null) return;
            current.stopForCleanup(); current.close(); connector = null;
        }
    }

    /** Metadata enumeration only: statistics may report zero for an absent namespace. */
    private void requireTable(PdkConnector opened) throws Throwable {
        var function = opened.functions().getGetTableNamesFunction();
        if (function == null) throw missing("table-names");
        var names = new Names(Set.of(request.table()));
        try { function.tableNames(opened.context(), 64, names::accept); }
        finally { names.seal(); }
        names.requireFound();
    }

    private void requireRangeField(PdkConnector opened, String name) throws Throwable {
        // A unique index can survive a change to NULL or a different column type.
        if (PdkSourceModelComparison.forVerifiedArtifact(connection.connectorId(), artifact)
                != SourceModelComparison.DECLARED_STRUCTURE) throw invalid("range." + name);
        var model = new CountTable().discover(opened);
        var field = model.getNameFieldMap().get(name);
        if (field == null || !name.equals(field.getName()) || !Boolean.FALSE.equals(field.getNullable()))
            throw invalid("range." + name);
        var projection = new LinkedHashMap<String, TapField>();
        projection.put(name, field);
        model.setNameFieldMap(projection);
        opened.fillFieldTypes(model);
        if (PdkTypeMapping.resolve(field.getTapType()).type() != TapstateType.INT64)
            throw invalid("range." + name);
        check();
    }

    private final class CountTable {
        private TapTable model;
        private String discoveredId;
        private boolean reading;

        TapTable discover(PdkConnector opened) throws Throwable {
            opened.connector().discoverSchema(opened.context(), List.of(request.table()), 2, this::discovered);
            return descriptor();
        }

        private synchronized void discovered(List<TapTable> tables) {
            try {
                check();
                if (reading || tables == null || tables.size() > 1) throw protocol();
                for (var table : tables) {
                    if (model != null || table == null) throw protocol();
                    var id = table.getId();
                    if ((!request.table().equals(id) && !request.table().equals(table.getName()))
                            || table.getNameFieldMap() == null || table.getNameFieldMap().isEmpty()
                            || table.getNameFieldMap().size() > 4096) throw protocol();
                    // The connector receives the mutable descriptor. Only discovery can establish its id.
                    discoveredId = id;
                    model = table;
                }
            } catch (RuntimeException | Error failure) {
                record(failure);
                throw failure;
            }
        }

        private synchronized TapTable descriptor() {
            check();
            if (model == null) throw protocol();
            reading = true;
            return model;
        }
    }

    private final class BatchCount {
        private static final int SIZE = 64;
        private final CountTable discovery = new CountTable();
        private long total;
        private boolean sealed;

        synchronized void accept(List<TapEvent> events, Object offset) {
            try {
                check();
                if (sealed || events == null || events.size() > SIZE) throw protocol();
                for (var event : events) {
                    if (!(event instanceof TapInsertRecordEvent row) || row.getAfter() == null
                            || !matchesTable(row.getTableId())) throw protocol();
                }
                total = Math.addExact(total, events.size());
            } catch (RuntimeException | Error failure) {
                record(failure);
                throw failure;
            }
        }
        private boolean matchesTable(String table) {
            return table != null && !table.isBlank() && (request.table().equals(table) || table.equals(discovery.discoveredId));
        }
        synchronized void seal() { sealed = true; }
    }

    private final class Names {
        private final Set<String> selected;
        private final Set<String> observed = new HashSet<>();
        private boolean sealed;
        Names(Set<String> selected) { this.selected=selected; }
        private int seen;
        synchronized void accept(List<String> names) {
            try {
                check();
                if (sealed || names == null || names.size() > 64) throw protocol();
                for (var name : names) {
                    if (name == null || name.isBlank() || name.length() > 512) throw protocol();
                    if (++seen > 16384) throw new TapstateException(ValidationError.VALUE_LIMIT_EXCEEDED,
                            Map.of("limit", "validation.countTableNames"), null);
                    if (selected.contains(name) && !observed.add(name)) throw protocol();
                    admitTable.accept(name);check();
                }
            } catch (RuntimeException | Error failed) { record(failed); throw failed; }
        }
        synchronized void seal() { sealed = true; }
        synchronized void requireFound() { check(); if (!observed.contains(request.table())) throw protocol(); }
    }

    private void check() {
        if (failures.get() != null) throw failure();
        if (cancelled || Thread.currentThread().isInterrupted()) throw new TapstateException(
                ValidationError.READ_CANCELLED, Map.of("table", request.table()), null);
        requireCurrent.run();
    }
    private void record(Throwable failed) { failures.record(failed); ValidationFailureLatch.addContext(failures.get(), failed); }
    private RuntimeException failure() {
        var failed = failures.get();
        if (failed instanceof Error fatal) throw fatal;
        if (failed instanceof TapstateException coded) return coded;
        if (failed instanceof InterruptedException) Thread.currentThread().interrupt();
        return new TapstateException(ValidationError.READ_FAILED, Map.of("table", request.table()), failed);
    }
    private TapstateException protocol() { return new TapstateException(ValidationError.READ_PROTOCOL_VIOLATION, Map.of("table", request.table()), null); }
    private TapstateException missing(String capability) { return new TapstateException(ConnectorError.CAPABILITY_MISSING,
            Map.of("connector", connection.connectorId(), "capability", capability), null); }
    private static TapstateException invalid(String field) { return new TapstateException(ValidationError.INVALID_CONTRACT, Map.of("field", "count." + field), null); }
}
