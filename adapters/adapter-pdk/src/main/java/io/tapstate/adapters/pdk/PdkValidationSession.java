package io.tapstate.adapters.pdk;

import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.value.TapValue;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.pdk.apis.entity.FilterResults;
import io.tapdata.pdk.apis.entity.Projection;
import io.tapdata.pdk.apis.entity.SortOn;
import io.tapdata.pdk.apis.entity.TapAdvanceFilter;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.ValidationError;
import io.tapstate.core.validation.ValidationKey;
import io.tapstate.core.validation.ValidationKeyBinding;
import io.tapstate.core.validation.ValidationFailureLatch;
import io.tapstate.core.validation.ValidationValues;
import io.tapstate.spi.store.ValidationReadHandle;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * One independent, non-reusable utility-query session. The caller admits the connection, model and
 * driver buffers before opening it, and must cancel it on its authorization/deadline signal. Blocking
 * construction, initialization, discovery and queries run on the query executor. Row delivery/codecs
 * run on a distinct admitted decoding executor, including joined off-thread callbacks, always under
 * the connector loader. Close can call blocking connector stop and therefore belongs on I/O too.
 * Each live read must own a query slot and a decode slot for its duration; backpressured reads must
 * not queue their callbacks behind each other on an undersized executor. This adapter does not
 * establish native ordering, read freshness or driver allocation guarantees.
 */
final class PdkValidationSession {
    /** Runs after independent discovery and before any business query or row decoding. */
    @FunctionalInterface interface ReadAdmission {
        PdkValidationCursor.Decoder prepare(TapTable model, PdkValidationCodecs codecs);
    }

    /** Supplies session-owned equality values under this connector's loader and fixed model.
     * TapValues are converted using the queried fields and registry. Native values are already encoded.
     */
    @FunctionalInterface interface MatchEncoding {
        Map<String, ?> encode(TapTable model, PdkValidationCodecs codecs, ValidationKey logicalKey);
    }

    sealed interface Request permits Scan, Lookup, Metadata {
        String table();
        List<String> ascendingKeys();
        List<String> projection();
        int batchSize();
        default List<String> matchFields() { return List.of(); }
    }

    /** Uses the same independent discovery/type binding without invoking a business query. */
    private record Metadata(String table, List<String> projection) implements Request {
        private Metadata {
            Objects.requireNonNull(table, "table"); projection = List.copyOf(projection);
            if (table.isBlank() || table.length() > 512 || projection.size() > 4096
                    || projection.stream().anyMatch(field -> field.isBlank() || field.length() > 512)
                    || projection.stream().distinct().count() != projection.size())
                throw new IllegalArgumentException("invalid independent metadata shape");
        }
        @Override public List<String> ascendingKeys() { return List.of(); }
        @Override public int batchSize() { return 1; }
    }

    /** Empty projection reads the complete row; a nonempty projection lists literal physical fields. */
    record Scan(String table, List<String> ascendingKeys, List<String> projection, int batchSize,
                boolean completeModel, boolean bindAfterDiscovery) implements Request {
        Scan(String table, List<String> ascendingKeys, List<String> projection, int batchSize, boolean completeModel) {
            this(table, ascendingKeys, projection, batchSize, completeModel, false);
        }
        Scan(String table, List<String> ascendingKeys, List<String> projection, int batchSize) {
            this(table, ascendingKeys, projection, batchSize, false);
        }
        Scan(String table, List<String> ascendingKeys, int batchSize) {
            this(table, ascendingKeys, List.of(), batchSize);
        }

        Scan {
            Objects.requireNonNull(table, "table");
            ascendingKeys = List.copyOf(ascendingKeys);
            projection = List.copyOf(projection);
            if (table.isBlank() || table.length() > 512 || ascendingKeys.isEmpty()
                    || ascendingKeys.size() > 32 || batchSize < 1 || batchSize > 64
                    || ascendingKeys.stream().anyMatch(key -> key.isBlank() || key.length() > 512)
                    || ascendingKeys.stream().distinct().count() != ascendingKeys.size()
                    || projection.size() > 4096
                    || projection.stream().anyMatch(field -> field.isBlank() || field.length() > 512)
                    || projection.stream().distinct().count() != projection.size()
                    || (!projection.isEmpty() && !projection.containsAll(ascendingKeys))) {
                throw new IllegalArgumentException("invalid independent scan shape");
            }
        }
    }

    /**
     * One complete conjunction lookup, optionally ordered. The fixed binding covers every predicate
     * field so returned facts can be checked without filling absent fields from the requested key.
     * The encoder separately admits native field syntax, value conversion, memory and query semantics.
     */
    record Lookup(String table, List<String> ascendingKeys, List<String> projection, int batchSize,
                  ValidationKeyBinding matchBinding, ValidationKey logicalKey) implements Request {
        Lookup {
            Objects.requireNonNull(table, "table");
            ascendingKeys = List.copyOf(ascendingKeys);
            projection = List.copyOf(projection);
            Objects.requireNonNull(matchBinding, "matchBinding");
            Objects.requireNonNull(logicalKey, "logicalKey");
            if (table.isBlank() || table.length() > 512 || ascendingKeys.size() > 32 || batchSize < 1 || batchSize > 64
                    || ascendingKeys.stream().anyMatch(key -> key.isBlank() || key.length() > 512)
                    || ascendingKeys.stream().distinct().count() != ascendingKeys.size()
                    || projection.size() > 4096 || projection.stream().anyMatch(field -> field.isBlank() || field.length() > 512)
                    || projection.stream().distinct().count() != projection.size()
                    || matchBinding.components().size() != logicalKey.parts().size()
                    || matchBinding.components().stream().anyMatch(component -> component.path().size() != 1)) {
                throw new IllegalArgumentException("invalid independent lookup shape");
            }
            for (int i = 0; i < matchBinding.components().size(); i++) {
                if (matchBinding.components().get(i).domain() != logicalKey.parts().get(i).kind()) {
                    throw new IllegalArgumentException("lookup binding and key domains differ");
                }
            }
            List<String> fields = matchBinding.components().stream().map(component -> component.path().getFirst()).toList();
            if (!projection.isEmpty() && (!projection.containsAll(ascendingKeys) || !projection.containsAll(fields))) {
                throw new IllegalArgumentException("lookup projection omits required fields");
            }
        }
        @Override public List<String> matchFields() {
            return matchBinding.components().stream().map(component -> component.path().getFirst()).toList();
        }
    }

    private final String connectorId;
    private final ConnectorRef artifact;
    private final Map<String, Object> settings;
    private final String codecBinding;
    private final Request scan;
    private final MatchEncoding matchEncoding;
    private final ReadAdmission admission;
    private final ExecutorService decodeIo;
    private final Runnable requireAuthorized;
    private final AtomicBoolean cancelled = new AtomicBoolean();
    private final ValidationFailureLatch failure = new ValidationFailureLatch();
    private final AtomicReference<PdkValidationActivityTask> delivery = new AtomicReference<>();
    private final Object callbackLock = new Object();
    private boolean queryOpen;
    private long queryGeneration;
    private final Object stopLock = new Object();
    // Publishes the original connector to cancellation; stopLock serializes its cleanup.
    @SuppressWarnings("java:S3077")
    private volatile PdkConnector connector;
    private final Object activityLock = new Object();
    private final CompletableFuture<Void> workersExited = new CompletableFuture<>();
    private volatile boolean queryExited;
    private final CompletableFuture<Void> cleanupCompleted = new CompletableFuture<>();
    private int decoding;
    private PdkValidationCursor.Decoder decoder;
    private int maxNativeFields;
    private final PdkValidationQueryCancellation queryCancellation = new PdkValidationQueryCancellation();

    private PdkValidationSession(String connectorId, ConnectorRef artifact, Map<String, Object> settings,
            String codecBinding, Request scan, ReadAdmission admission, MatchEncoding matchEncoding,
            Runnable requireAuthorized, ExecutorService decodeIo) {
        this.connectorId = Objects.requireNonNull(connectorId, "connectorId");
        this.artifact = Objects.requireNonNull(artifact, "artifact");
        // Nested settings must already belong to the admitted, fixed run configuration.
        this.settings = PdkValidationReads.boundedConnection(
                new io.tapstate.spi.store.ConnectionConfig(connectorId,connectorId,settings),artifact).settings();
        this.codecBinding = Objects.requireNonNull(codecBinding, "codecBinding");
        this.scan = Objects.requireNonNull(scan, "scan");
        this.admission = Objects.requireNonNull(admission, "admission");
        this.matchEncoding = matchEncoding;
        this.decodeIo = Objects.requireNonNull(decodeIo, "decodeIo");
        this.requireAuthorized = Objects.requireNonNull(requireAuthorized, "requireAuthorized");
        if (connectorId.isBlank() || codecBinding.isBlank()) throw new IllegalArgumentException("missing reader identity");
    }

    static ValidationReadHandle scan(String connectorId, ConnectorRef artifact, Map<String, Object> settings,
            String codecBinding, Scan scan, ReadAdmission admission, Runnable requireAuthorized,
            ExecutorService io, ExecutorService decodeIo, int maxInFlightRows, ValidationValues.Limits rowLimits) {
        return scan(connectorId,artifact,settings,codecBinding,scan,admission,requireAuthorized,io,decodeIo,maxInFlightRows,rowLimits,PdkValidationReads.POSTGRES_NATIVE_FIELDS);
    }
    static ValidationReadHandle scan(String connectorId, ConnectorRef artifact, Map<String, Object> settings,
            String codecBinding, Scan scan, ReadAdmission admission, Runnable requireAuthorized,
            ExecutorService io, ExecutorService decodeIo, int maxInFlightRows, ValidationValues.Limits rowLimits,int nativeFieldLimit) {
        if (io == decodeIo) throw new IllegalArgumentException("query and decoding require distinct executors");
        var session = new PdkValidationSession(connectorId, artifact, settings, codecBinding, scan,
                admission, null, requireAuthorized, decodeIo);
        return session.open(io, maxInFlightRows, rowLimits,nativeFieldLimit);
    }

    static ValidationReadHandle lookup(String connectorId, ConnectorRef artifact, Map<String, Object> settings,
            String codecBinding, Lookup lookup, ReadAdmission admission, MatchEncoding encoding, Runnable requireAuthorized,
            ExecutorService io, ExecutorService decodeIo, int maxInFlightRows, ValidationValues.Limits rowLimits) {
        if (io == decodeIo) throw new IllegalArgumentException("query and decoding require distinct executors");
        var session = new PdkValidationSession(connectorId, artifact, settings, codecBinding, lookup,
                admission, Objects.requireNonNull(encoding, "encoding"), requireAuthorized, decodeIo);
        return session.open(io, maxInFlightRows, rowLimits);
    }

    static ValidationReadHandle inspect(String connectorId, ConnectorRef artifact, Map<String, Object> settings,
            String table, List<String> projection, Consumer<TapTable> capture, Runnable requireAuthorized,
            ExecutorService io, ExecutorService decodeIo, ValidationValues.Limits rowLimits) {
        if (io == decodeIo) throw new IllegalArgumentException("query and decoding require distinct executors");
        var session = new PdkValidationSession(connectorId, artifact, settings, "independent-metadata-v1",
                new Metadata(table, projection), (model, codecs) -> {
                    capture.accept(model);
                    return raw -> { throw new IllegalStateException("metadata discovery cannot deliver a business row"); };
                }, null, requireAuthorized, decodeIo);
        return session.open(io, 1, rowLimits);
    }

    private ValidationReadHandle open(ExecutorService io, int maxInFlightRows, ValidationValues.Limits rowLimits) {
        return open(io,maxInFlightRows,rowLimits,PdkValidationReads.POSTGRES_NATIVE_FIELDS);
    }
    private ValidationReadHandle open(ExecutorService io,int maxInFlightRows,ValidationValues.Limits rowLimits,int nativeFieldLimit){
        if(nativeFieldLimit<1||nativeFieldLimit>PdkValidationReads.POSTGRES_NATIVE_FIELDS)throw new IllegalArgumentException("invalid native field bound");
        maxNativeFields=Math.min(rowLimits.nodes(),nativeFieldLimit);
        var cursor = new PdkValidationCursor(scan.table(), this::read, row -> {
            if(PdkValidationReads.boundedPostgresPages(artifact)&&row.size()>maxNativeFields)
                throw new TapstateException(ValidationError.VALUE_LIMIT_EXCEEDED,Map.of("limit","validation.nativeFields"),null);
            var selected=project(row);
            if(PdkValidationReads.boundedPostgresPages(artifact))requireBoundedPostgresValues(connectorId,selected);
            return decoder.decode(selected);
        },
                this::checkActive, this::cancel, io, maxInFlightRows, rowLimits, queryCancellation);
        cursor.workersExited().whenComplete((ignored, error) -> activityExited(true, error));
        return new PdkValidationReads.ManagedRead() {
            @Override public java.util.Optional<Row> next() { return cursor.next(); }
            @Override public void close() {
                var cleanup = new ValidationFailureLatch();
                try { cursor.close(); } catch (RuntimeException | Error failed) { cleanup.record(failed); }
                // A cursor's close is idempotent; native cleanup remains retryable on this same handle.
                try { if (queryExited) finish(); }
                catch (RuntimeException | Error failed) { cleanup.record(failed); }
                completeCleanup();
                if (cleanup.get() instanceof Error fatal) throw fatal;
                if (cleanup.get() instanceof RuntimeException failed) throw failed;
            }
            @Override public CompletionStage<Void> workersExited() { return workersExited.minimalCompletionStage(); }
            @Override public CompletionStage<Void> rowsReleased() { return cursor.rowsReleased(); }
            @Override public CompletionStage<Void> cleanupCompleted() { return cleanupCompleted.minimalCompletionStage(); }
        };
    }

    static void requireBoundedPostgresValues(String connectorId,Map<String,Object> row){
        // A native array can contradict incomplete model metadata; never enter its expanding codec.
        for(var entry:row.entrySet())if(entry.getValue() instanceof java.sql.Array)
            throw new TapstateException(ValidationError.RULE_UNSUPPORTED,Map.of("node",connectorId,"field",entry.getKey(),
                    "rule","native-nested-codec-expansion-unproven"),null);
    }

    private void requirePostgresBufferCapability(){
        try{
            var loader=Thread.currentThread().getContextClassLoader();
            var driver=Class.forName("org.postgresql.Driver",false,loader);
            var parser=Class.forName("org.postgresql.util.PGPropertyMaxResultBufferParser",false,loader);
            var method=parser.getMethod("parseProperty",String.class);
            if(method.getReturnType()!=long.class||!java.lang.reflect.Modifier.isStatic(method.getModifiers())
                    ||driver.getProtectionDomain().getCodeSource()==null||parser.getProtectionDomain().getCodeSource()==null
                    ||!driver.getProtectionDomain().getCodeSource().getLocation().equals(parser.getProtectionDomain().getCodeSource().getLocation()))
                throw new NoSuchMethodException("unproven native result buffer implementation");
        }catch(ReflectiveOperationException|LinkageError unavailable){
            throw new TapstateException(ConnectorError.CAPABILITY_MISSING,Map.of("connector",connectorId,"capability","postgres-result-buffer"),unavailable);
        }
    }

    private void activityExited(boolean query, Throwable error) {
        if (error != null) {
            while (error instanceof java.util.concurrent.CompletionException && error.getCause() != null) error = error.getCause();
            failure.record(error);
            ValidationFailureLatch.addContext(failure.get(), error);
        }
        boolean complete;
        synchronized (activityLock) {
            if (query) queryExited = true;
            else decoding--;
            complete = queryExited && decoding == 0;
        }
        // Completion callbacks run outside internal locks and retain fatal errors after cancellation.
        if (complete) {
            Throwable primary = failure.get();
            if (primary == null) workersExited.complete(null);
            else workersExited.completeExceptionally(primary);
            completeCleanup();
        }
    }

    private void read(Consumer<FilterResults> rows) throws Throwable {
        Throwable primary = null;
        try {
            checkActive();
            // No production node, notes store, connection, registry or mutable connector is borrowed.
            PdkConnector opened = PdkConnector.open(connectorId, artifact, settings);
            connector = opened;
            checkActive();
            opened.underLoader(() -> {
                var query = opened.functions().getQueryByAdvanceFilterFunction();
                if (query == null) throw new TapstateException(ConnectorError.CAPABILITY_MISSING,
                        Map.of("connector", connectorId, "capability", "query-by-advance-filter"), null);
                invoke(() -> { opened.connector().init(opened.context()); return null; });
                checkAlive(opened);
                boolean paged=PdkValidationReads.boundedPostgresPages(artifact);
                if(paged)requirePostgresBufferCapability();
                TapTable model = discover(opened);
                checkAlive(opened);
                var codecs = new PdkValidationCodecs(connectorId, codecBinding, opened.codecs(),
                        PdkBsonDecimal.usesBsonModel(artifact.className()));
                var admittedDecoder = Objects.requireNonNull(admission.prepare(model, codecs), "admitted decoder");
                var modelFields = model.getNameFieldMap();
                // Paired binding can defer this check through discovery, but admission is now complete.
                if (modelFields == null || !modelFields.keySet().containsAll(scan.ascendingKeys())) throw protocol();
                decoder = raw -> {
                    ValidationValues.Row decoded = admittedDecoder.decode(raw);
                    if (scan instanceof Lookup lookup) {
                        var actual = lookup.matchBinding().read(decoded);
                        if (!(actual instanceof ValidationKeyBinding.Bound bound) || !lookup.logicalKey().equals(bound.key())) throw protocol();
                    }
                    return decoded;
                };
                checkAlive(opened);
                var fields = scan.projection().isEmpty() ? modelFields.values()
                        : scan.projection().stream().map(modelFields::get).toList();
                if(paged&&fields.size()>maxNativeFields)
                    throw new TapstateException(ValidationError.VALUE_LIMIT_EXCEEDED,Map.of("limit","validation.nativeFields"),null);
                if (scan instanceof Metadata) return null;
                if(paged)for(var field:fields){
                    var type=PdkTypeMapping.resolve(field.getTapType()).type();
                    if(type==io.tapstate.core.common.TapstateType.ARRAY||type==io.tapstate.core.common.TapstateType.MAP)
                        throw new TapstateException(ValidationError.RULE_UNSUPPORTED,Map.of("node",connectorId,"field",field.getName(),
                                "rule","native-nested-codec-expansion-unproven"),null);
                }
                if (paged) {
                    for (var field : fields) {
                        if (PdkTypeMapping.resolve(field.getTapType()).type() == io.tapstate.core.common.TapstateType.UNKNOWN)
                            throw new TapstateException(ValidationError.RULE_UNSUPPORTED,Map.of("node",connectorId,"field",field.getName(),"rule","field-model-unknown"),null);
                    }
                }
                if(paged&&scan.ascendingKeys().isEmpty())throw new TapstateException(ConnectorError.CAPABILITY_MISSING,
                        Map.of("connector",connectorId,"capability","bounded-query-stable-order"),null);
                TapAdvanceFilter filter = TapAdvanceFilter.create().batchSize(scan.batchSize());
                for (String key : scan.ascendingKeys()) filter.sort(SortOn.ascending(key));
                if (scan instanceof Lookup lookup) filter.match(match(model, codecs, lookup));
                if (!scan.projection().isEmpty()) {
                    Projection projection = Projection.create();
                    scan.projection().forEach(projection::include);
                    filter.projection(projection);
                }
                // Related readers overlap their parents. Keep each native lookup page within
                // the batch charged by its caller, including the final short-page check.
                int pageRows = scan instanceof Lookup ? scan.batchSize() : PdkValidationReads.POSTGRES_PAGE_ROWS;
                int offset=0;
                for(;;){
                    if(paged)filter.limit(pageRows).skip(offset);
                    var received=new java.util.concurrent.atomic.AtomicInteger();
                    final long generation;
                    synchronized(callbackLock){queryOpen=true;generation=++queryGeneration;}
                    try{
                        invoke(()->{
                            query.query(opened.context(),filter,model,result->{
                                if(paged&&result!=null&&result.getResults()!=null
                                        &&received.addAndGet(result.getResults().size())>pageRows)throw protocol();
                                deliver(opened,rows,result,generation);
                            });return null;
                        });
                    }finally{
                        synchronized(callbackLock){queryOpen=false;if(delivery.get()!=null)failure.record(protocol());}
                    }
                    checkAlive(opened);
                    if(!paged||received.get()<pageRows)break;
                    if(offset>Integer.MAX_VALUE-pageRows)
                        throw new TapstateException(ValidationError.VALUE_LIMIT_EXCEEDED,Map.of("limit","validation.nativeOffset"),null);
                    offset+=pageRows;
                }
                return null;
            });
        } catch (Throwable reported) {
            failure.record(reported);
            primary = failure.get();
            ValidationFailureLatch.addContext(primary, reported);
        } finally {
            try { finish(); }
            catch (Throwable cleanup) {
                failure.record(cleanup);
                Throwable dominant = failure.get();
                ValidationFailureLatch.addContext(dominant, primary);
                ValidationFailureLatch.addContext(dominant, cleanup);
            }
        }
        Throwable result=failure.get();
        if(result!=null)throw result;
    }

    private DataMap match(TapTable model, PdkValidationCodecs codecs, Lookup lookup) {
        Map<String, ?> encoded = Objects.requireNonNull(matchEncoding.encode(model, codecs, lookup.logicalKey()), "encoded lookup");
        List<String> fields = lookup.matchFields();
        if (encoded.size() != fields.size() || !encoded.keySet().containsAll(fields)) {
            throw new TapstateException(ValidationError.INVALID_CONTRACT, Map.of("field", "lookup.matchFields"), null);
        }
        DataMap values = DataMap.create();
        for (String field : fields) {
            Object value = encoded.get(field);
            if (value == null) throw new TapstateException(ValidationError.INVALID_CONTRACT, Map.of("field", "lookup.nullMatch"), null);
            // The admitted encoder owns nested/native values. Never expose its map to connector mutation.
            values.put(field, value);
        }
        if (values.values().stream().anyMatch(TapValue.class::isInstance)) {
            codecs.encodeLookupMatch(model, values);
            for (String field : fields) {
                Object value = values.get(field);
                if (value == null || value instanceof TapValue<?, ?>) throw codecs.unavailable(field);
            }
        }
        checkActive();
        return values;
    }

    private void deliver(PdkConnector opened, Consumer<FilterResults> consumer, FilterResults result,long generation) {
        PdkValidationActivityTask task = new PdkValidationActivityTask(() -> {
            try {
                return opened.underLoader(() -> {
                    checkActive();
                    consumer.accept(result);
                    return null;
                });
            } catch (RuntimeException | Error failure) { throw failure; }
            catch (Throwable failure) { throw readFailed(failure); }
        });
        boolean tracked = false;
        try {
            synchronized (callbackLock) {
                checkActive();
                if (!queryOpen || generation!=queryGeneration || delivery.get() != null) throw protocol();
                synchronized (activityLock) {
                    if (queryExited || decoding != 0) throw protocol();
                    decoding++;
                }
                tracked = true;
                delivery.set(task);
            }
            var trackedExit = task.exited().whenComplete((ignored, error) -> activityExited(false, error));
            // A callback retains its driver batch until decoding has completed. Concurrent callbacks
            // are refused before submitting, so this bridge never builds a queue of raw batches.
            decodeIo.execute(task);
            task.get();
            // FutureTask publishes its value before run() finishes. Do not admit the next raw batch
            // until this decode body has exited and its activity registration has been retired.
            trackedExit.toCompletableFuture().get();
        } catch (RejectedExecutionException rejected) {
            task.cancel(true);
            var failure = readFailed(rejected);
            this.failure.record(failure);
            throw failure;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            task.cancel(true);
            var failure = new TapstateException(ValidationError.READ_CANCELLED, Map.of("table", scan.table()), interrupted);
            this.failure.record(failure);
            throw failure;
        } catch (ExecutionException failed) {
            Throwable cause = failed.getCause();
            failure.record(cause);
            if (cause instanceof RuntimeException runtime) throw runtime;
            if (cause instanceof Error error) throw error;
            throw readFailed(cause);
        } catch (CancellationException stopped) {
            var failure = new TapstateException(ValidationError.READ_CANCELLED, Map.of("table", scan.table()), stopped);
            this.failure.record(failure);
            throw failure;
        } catch (RuntimeException | Error failed) {
            task.cancel(true);
            failure.record(failed);
            throw failed;
        } finally {
            if (!tracked) task.cancel(true);
            delivery.compareAndSet(task, null);
        }
    }

    private TapstateException readFailed(Throwable cause) {
        return new TapstateException(ValidationError.READ_FAILED, Map.of("table", scan.table()), cause);
    }

    private TapTable discover(PdkConnector opened) throws Throwable {
        var discovery = new Discovery();
        try {
            invoke(() -> {
                opened.connector().discoverSchema(opened.context(), List.of(scan.table()), 2, discovery::accept);
                return null;
            });
        } finally { discovery.seal(); }
        TapTable model = discovery.result();
        if (model.getNameFieldMap() == null || model.getNameFieldMap().size() > 4096) throw protocol();
        if (scan instanceof Metadata) {
            for (var field : scan.projection()) {
                if (!model.getNameFieldMap().containsKey(field))
                    throw new TapstateException(ValidationError.RULE_UNSUPPORTED,
                            Map.of("node", connectorId, "field", field, "rule", "key-field-missing"), null);
            }
        }
        // Direct full scans resolve missing key fields against the paired models before query admission.
        if (!(scan instanceof Scan direct && direct.bindAfterDiscovery()) && !model.getNameFieldMap().keySet().containsAll(scan.ascendingKeys())
                || !model.getNameFieldMap().keySet().containsAll(scan.matchFields())
                || !model.getNameFieldMap().keySet().containsAll(scan.projection())) throw protocol();
        if (!scan.projection().isEmpty() && !(scan instanceof Scan request && request.completeModel())) {
            var required = new LinkedHashMap<String, io.tapdata.entity.schema.TapField>();
            for (String field : scan.projection()) required.put(field, model.getNameFieldMap().get(field));
            // Unused fields must not participate in type/codec admission for a key-only read.
            model.setNameFieldMap(required);
        }
        invoke(() -> { opened.fillFieldTypes(model); return null; });
        return model;
    }

    private Map<String, Object> project(Map<String, Object> row) {
        if (scan.projection().isEmpty()) return row;
        Map<String, Object> selected = new LinkedHashMap<>();
        for (String field : scan.projection()) {
            if (row.containsKey(field)) selected.put(field, row.get(field));
        }
        // Some connectors return extra fields even with an inclusion projection. Their allocation
        // still requires separate admission, but their values must not invoke codecs for this read.
        // Preserve absent versus explicit null: never fill a missing physical key from the request.
        return Collections.unmodifiableMap(selected);
    }

    private final class Discovery {
        private boolean sealed;
        private TapTable model;

        private synchronized void accept(List<TapTable> tables) {
            try {
                checkActive();
                if (sealed || tables == null || tables.size() > 2) throw protocol();
                for (TapTable table : tables) {
                    if (table == null || model != null || !(scan.table().equals(table.getId())
                            || scan.table().equals(table.getName()))) throw protocol();
                    model = table;
                }
            } catch (TapstateException invalid) {
                failure.record(invalid);
                throw invalid;
            }
        }

        private synchronized void seal() { sealed = true; }
        private synchronized TapTable result() {
            throwFailure();
            if (model == null) throw protocol();
            return model;
        }
    }

    private <T> T invoke(PdkConnector.Action<T> operation) throws Throwable {
        try { return operation.run(); }
        catch (TapstateException | Error reported) {
            failure.record(reported);
            throw reported;
        } catch (Throwable reported) {
            var coded = readFailed(reported);
            failure.record(coded);
            throw coded;
        }
    }

    private void throwFailure() {
        Throwable first = failure.get();
        if (first instanceof RuntimeException runtime) throw runtime;
        if (first instanceof Error error) throw error;
        if (first != null) throw readFailed(first);
    }

    private void checkActive() {
        throwFailure();
        try {
            if (cancelled.get()) throw new TapstateException(ValidationError.READ_CANCELLED,
                    Map.of("table", scan.table()), null);
            requireAuthorized.run();
        } catch (RuntimeException | Error reported) {
            failure.record(reported);
            throwFailure();
        }
    }

    private void checkAlive(PdkConnector opened) {
        checkActive();
        if (!opened.isAlive()) throw new TapstateException(ConnectorError.READ_ABANDONED,
                Map.of("connector", connectorId), null);
    }

    private TapstateException protocol() {
        return new TapstateException(ValidationError.READ_PROTOCOL_VIOLATION, Map.of("table", scan.table()), null);
    }

    private void cancel() {
        if (cancelled.compareAndSet(false, true)) {
            PdkValidationActivityTask pending = delivery.get();
            if (pending != null) pending.cancel(true);
        }
        // The original query still owns its native result and statement cleanup. Its cancellation
        // signal and worker interruption must unwind those resources before finish disconnects the
        // plugin. An interrupt-ignoring invocation keeps its original handle and exit receipt.
    }

    private void completeCleanup() {
        boolean exited;
        synchronized (activityLock) { exited = queryExited && decoding == 0; }
        if (exited && connector == null) cleanupCompleted.complete(null);
    }

    private void finish() {
        // A cancelled Future is not an exited query. Once cleanup starts, host cancellation must not
        // interrupt the connector's close operation; prior interruption is restored after it exits.
        boolean interrupted = queryCancellation.enterCleanup();
        try {
            synchronized (stopLock) {
                PdkConnector opened = connector;
                if (opened == null) return;
                // Keep the original connector and its loader available after a failed stop. Host close
                // alone cannot prove native resources ended, and a new connector cannot clean them up.
                stop(opened);
                opened.close();
                connector = null;
            }
        } finally { if (interrupted) Thread.currentThread().interrupt(); }
    }

    private void stop(PdkConnector opened) {
        // A caller may itself be cancelled. Its existing flag must not abort mandatory close work.
        boolean interrupted = Thread.interrupted();
        try {
            invoke(() -> { opened.stopForCleanup(); return null; });
        } catch (RuntimeException | Error failure) { throw failure; }
        catch (Throwable failure) {
            throw new TapstateException(ValidationError.READ_FAILED, Map.of("table", scan.table()), failure);
        } finally { if (interrupted) Thread.currentThread().interrupt(); }
    }
}
