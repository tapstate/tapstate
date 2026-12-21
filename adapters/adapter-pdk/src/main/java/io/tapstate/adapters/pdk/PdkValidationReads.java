package io.tapstate.adapters.pdk;

import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapRaw;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.*;
import io.tapstate.spi.store.ConnectionConfig;
import io.tapstate.spi.store.SourceTable;
import io.tapstate.spi.store.ValidationReadHandle;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

/**
 * Portable access to independent utility-query sessions. The caller pins the actual saved
 * configuration hash and artifact, admits native ordering and allocation, and retains its budget
 * until close, both worker/row lifetime stages and native cleanup complete. No production context or mutable PDK model escapes.
 */
public final class PdkValidationReads {
    public static final int POSTGRES_PAGE_ROWS=64;
    public static final int POSTGRES_NATIVE_FIELDS=8192;
    public static final long POSTGRES_RESULT_BYTES=16L*1024*1024;
    // A related reader overlaps its parent. Cap the driver before charging this smaller window.
    public static final long RELATION_RESULT_BYTES = POSTGRES_RESULT_BYTES / 2;
    /** A native allocation quirk, not connector eligibility or a new read permission. */
    public static boolean boundedPostgresPages(ConnectorRef artifact){return artifact.className().equals("io.tapdata.connector.postgres.PostgresConnector");}
    /** Caps this independent utility connection without changing the saved Source or security options. */
    public static ConnectionConfig boundedConnection(ConnectionConfig original,ConnectorRef artifact){
        return boundedConnection(original, artifact, POSTGRES_RESULT_BYTES);
    }
    static ConnectionConfig boundedConnection(ConnectionConfig original, ConnectorRef artifact, long byteLimit) {
        Objects.requireNonNull(original);Objects.requireNonNull(artifact);
        if(!boundedPostgresPages(artifact))return original;
        var settings=new LinkedHashMap<String,Object>(original.settings());
        if(settings.get("databaseUrlPattern")!=null)throw unsupported("databaseUrlPattern","native-result-buffer-unproven");
        Object ext=settings.get("extParams");
        if(ext!=null&&!(ext instanceof String))throw unsupported("extParams","native-result-buffer-parameters");
        // The Java connector consumes this bean property; legacy API schema aliases are not reinterpreted.
        String value=ext!=null?(String)ext:"";
        if(value.startsWith("?"))value=value.substring(1);
        if(value.startsWith(":"))throw unsupported("extParams","native-result-buffer-parameters");
        var parameters=new ArrayList<String>();long maximum=byteLimit;
        try{
            for(var parameter:value.split("&")){
                if(parameter.isEmpty())continue;
                var pair=parameter.split("=",2);
                if(java.net.URLDecoder.decode(pair[0],java.nio.charset.StandardCharsets.UTF_8).equals("maxResultBuffer")){
                    if(pair.length!=2)throw new IllegalArgumentException("missing buffer bound");
                    maximum=Math.min(maximum,configuredBufferBytes(java.net.URLDecoder.decode(pair[1],java.nio.charset.StandardCharsets.UTF_8)));
                }else parameters.add(parameter);
            }
            if(settings.get("properties") instanceof Map<?,?> properties&&properties.get("maxResultBuffer")!=null)
                maximum=Math.min(maximum,configuredBufferBytes(String.valueOf(properties.get("maxResultBuffer"))));
        }catch(IllegalArgumentException|ArithmeticException invalid){throw unsupported("extParams.maxResultBuffer","native-result-buffer-parameters");}
        parameters.add("maxResultBuffer="+maximum);
        String bounded="?"+String.join("&",parameters);
        settings.put("extParams",bounded);
        return new ConnectionConfig(original.id(),original.connectorId(),settings);
    }
    private static long configuredBufferBytes(String value){
        if(value.strip().equals("-1"))return POSTGRES_RESULT_BYTES;
        var parsed=java.util.regex.Pattern.compile("([0-9]+)([kKmMgGtT]|p|pct|percent)?").matcher(value.strip());
        if(!parsed.matches())throw new IllegalArgumentException("unrecognized buffer bound");
        long amount=Long.parseLong(parsed.group(1));String unit=parsed.group(2)==null?"":parsed.group(2).toLowerCase(java.util.Locale.ROOT);
        if(amount==0)return 0;
        if(unit.equals("p")||unit.equals("pct")||unit.equals("percent"))return Math.max(1,Math.multiplyExact(Runtime.getRuntime().maxMemory()/100,Math.min(amount,90)));
        // Choosing the decimal interpretation never enlarges an existing binary-unit bound.
        long multiplier=switch(unit){case "k"->1000L;case "m"->1000000L;case "g"->1000000000L;case "t"->1000000000000L;default->1L;};
        return Math.multiplyExact(amount,multiplier);
    }

    interface ManagedRead extends ValidationReadHandle {
        CompletionStage<Void> cleanupCompleted();
    }

    /** Successful release of this adapter's native handle, separately from worker and row exit. */
    public static CompletionStage<Void> cleanupCompleted(ValidationReadHandle reader) {
        if (!(reader instanceof ManagedRead managed)) throw new IllegalArgumentException("not an independent PDK read");
        return managed.cleanupCompleted();
    }

    public record Binding(String modelVersion, String codecBinding) {
        public Binding {
            Objects.requireNonNull(modelVersion); Objects.requireNonNull(codecBinding);
        }
    }
    /** Derive the codec from the exact discovered model, retained artifact and CONFIG revision. */
    public static Binding discoveredBinding(ConnectorRef artifact, String configurationHash, String version) {
        return new Binding(version, PdkValidationModelVersion.codecBinding(artifact, configurationHash, version));
    }
    public record Metadata(SourceTable model, Binding binding) {
        public Metadata { Objects.requireNonNull(model); Objects.requireNonNull(binding); }
    }
    public static final class MetadataRead implements AutoCloseable {
        private final ValidationReadHandle reader;
        private final AtomicReference<Metadata> result;
        private MetadataRead(ValidationReadHandle reader, AtomicReference<Metadata> result) {
            this.reader=reader; this.result=result;
        }
        /** Blocking, single-consumer completion of metadata discovery; it never reads business rows. */
        public Metadata result() {
            var unexpected=reader.next();
            if(unexpected.isPresent()) {
                unexpected.orElseThrow().close();
                throw new IllegalStateException("metadata reader returned a business row");
            }
            return Objects.requireNonNull(result.get(),"completed independent metadata");
        }
        @Override public void close(){reader.close();}
        public CompletionStage<Void> workersExited(){return reader.workersExited();}
        public CompletionStage<Void> rowsReleased(){return reader.rowsReleased();}
        public CompletionStage<Void> cleanupCompleted(){return PdkValidationReads.cleanupCompleted(reader);}
    }

    public enum ModelScope {
        LEGACY, STRUCTURAL, SAVED_FULL, SAVED_STRUCTURAL;

        public static ModelScope forSavedVersion(String version) {
            if (version.startsWith(PdkValidationModelVersion.STRUCTURAL_SCOPE_PROFILE + ":")) return SAVED_STRUCTURAL;
            if (version.startsWith(PdkValidationModelVersion.PROFILE + ":")) return SAVED_FULL;
            return LEGACY;
        }

        String version(TapTable model, ConnectorRef artifact) {
            // Recheck saved bindings under the profile recorded when their tasks were compiled.
            return switch (this) {
                case SAVED_FULL -> PdkValidationModelVersion.of(model);
                case SAVED_STRUCTURAL -> PdkValidationModelVersion.declaredStructuralVersion(model);
                case STRUCTURAL -> PdkValidationModelVersion.structuralScopeVersion(model, artifact);
                case LEGACY -> PdkValidationModelVersion.scopeVersion(model, artifact);
            };
        }
    }

    private PdkValidationReads(){}

    /** Projection is empty for the complete model, or the exact confirmed keys for key-only reads. */
    public static MetadataRead inspect(ConnectionConfig connection, ConnectorRef artifact, String configurationHash,
            String table, List<String> projection, Runnable requireCurrent, ExecutorService query,
            ExecutorService decode, ValidationValues.Limits rowLimits) {
        return inspect(connection, artifact, configurationHash, table, projection, ModelScope.LEGACY,
                requireCurrent, query, decode, rowLimits);
    }

    public static MetadataRead inspect(ConnectionConfig connection, ConnectorRef artifact, String configurationHash,
            String table, List<String> projection, ModelScope scope, Runnable requireCurrent, ExecutorService query,
            ExecutorService decode, ValidationValues.Limits rowLimits) {
        inputs(connection,artifact,configurationHash);
        Objects.requireNonNull(scope, "model scope");
        var result=new AtomicReference<Metadata>();
        var reader=deferred(table,query,decode,submit->PdkValidationSession.inspect(connection.connectorId(),artifact,connection.settings(),table,projection,model->{
            var described=describe(table,model,scope,artifact,configurationHash);
            if(!result.compareAndSet(null,described))throw invalid("metadata.repeatedModel");
        },requireCurrent,submit,decode,rowLimits));
        return new MetadataRead(reader,result);
    }

    private static Metadata describe(String table, TapTable model, ModelScope scope, ConnectorRef artifact, String hash) {
        String version = scope.version(model, artifact);
        var structural = PdkSchemaDiscoverer.validationModel(List.of(model), artifact.className()).tables().getFirst();
        if (!table.equals(structural.name())) throw invalid("metadata.tableScope");
        return new Metadata(structural, discoveredBinding(artifact, hash, version));
    }

    /** A single full-column scan. Its worker owns discovery, decoder and query in one loader.
     * The consumer checks both models and confirms both decoders before calling either next().
     * The pair must own two independent query and decode slots until the exit receipts arrive. */
    public static final class PreparedScan implements ManagedRead {
        private final String table;
        private final Runnable guard;
        private final CompletableFuture<Metadata> metadata = new CompletableFuture<>();
        private final CompletableFuture<List<ValidationKeyBinding.Component>> keys = new CompletableFuture<>();
        private final CompletableFuture<Void> ready = new CompletableFuture<>();
        private final CompletableFuture<Void> requested = new CompletableFuture<>();
        private final Startable reader;

        public PreparedScan(ConnectionConfig connection, ConnectorRef artifact, String hash, String table,
                List<String> order, ModelScope scope, Runnable guard, ExecutorService query, ExecutorService decode,
                int capacity, ValidationValues.Limits limits) {
            inputs(connection, artifact, hash);
            this.table = table;
            this.guard = Objects.requireNonNull(guard);
            var scan = new PdkValidationSession.Scan(table, order, List.of(), Math.min(capacity, 64), true, true);
            reader = deferred(table, query, decode, submit -> PdkValidationSession.scan(connection.connectorId(),
                    artifact, connection.settings(), "independent-metadata-v1", scan, (model, codecs) -> {
                        var observed = describe(table, model, scope, artifact, hash);
                        metadata.complete(observed);
                        var confirmed = await(keys);
                        if (!fields(confirmed).equals(scan.ascendingKeys())) throw invalid("direct.keyOrder");
                        var binding = observed.binding();
                        var decoded = decoder(model, codecs.withBinding(binding.codecBinding()), artifact, hash,
                                binding, confirmed, limits, false);
                        ready.complete(null);
                        await(requested);
                        requireModel(model, artifact, hash, binding, "beforeQuery");
                        return decoded;
                    }, guard, submit, decode, capacity, limits));
            reader.workersExited().whenComplete((ignored, failure) -> {
                if (ready.isDone()) return;
                Throwable cause = failure == null ? cancelled(null) : failure;
                metadata.completeExceptionally(cause);
                ready.completeExceptionally(cause);
            });
        }

        public void discover() { reader.start(); }
        public Metadata metadata() { return await(metadata); }
        public void confirm(List<ValidationKeyBinding.Component> confirmed) {
            keys.complete(List.copyOf(confirmed));
            await(ready);
        }
        @Override public Optional<Row> next() {
            if (!ready.isDone()) throw new IllegalStateException("Direct scan is not confirmed");
            await(ready);
            requested.complete(null);
            return reader.next();
        }
        @Override public void close() { reader.close(); }
        @Override public CompletionStage<Void> workersExited() { return reader.workersExited(); }
        @Override public CompletionStage<Void> rowsReleased() { return reader.rowsReleased(); }
        @Override public CompletionStage<Void> cleanupCompleted() { return PdkValidationReads.cleanupCompleted(reader); }

        private <T> T await(CompletableFuture<T> stage) {
            for (;;) {
                guard.run();
                try { return stage.get(50, TimeUnit.MILLISECONDS); }
                catch (java.util.concurrent.TimeoutException waiting) { /* Recheck authority and the deadline. */ }
                catch (InterruptedException stopped) {
                    Thread.currentThread().interrupt();
                    throw cancelled(stopped);
                } catch (java.util.concurrent.ExecutionException failed) {
                    if (failed.getCause() instanceof RuntimeException error) throw error;
                    if (failed.getCause() instanceof Error fatal) throw fatal;
                    throw new TapstateException(ValidationError.READ_FAILED, Map.of("table", table), failed.getCause());
                }
            }
        }
        private TapstateException cancelled(Throwable cause) {
            return new TapstateException(ValidationError.READ_CANCELLED, Map.of("table", table), cause);
        }
    }

    /**
     * Construction submits no work; first next starts after the caller owns the lifetime handle.
     * The independent scan returns a complete ascending stream. Native bounded pages have no overall result limit.
     */
    public static ValidationReadHandle scan(ConnectionConfig connection, ConnectorRef artifact, String configurationHash,
            String table, Binding expected, List<ValidationKeyBinding.Component> keys, boolean fullColumns,
            Runnable requireCurrent, ExecutorService query, ExecutorService decode, int capacity,
            ValidationValues.Limits rowLimits) {
        return scan(connection,artifact,configurationHash,table,expected,keys,fullColumns,requireCurrent,query,decode,capacity,rowLimits,POSTGRES_NATIVE_FIELDS);
    }
    /** The caller admits this effective model/projection field bound before the native query starts. */
    public static ValidationReadHandle scan(ConnectionConfig connection, ConnectorRef artifact, String configurationHash,
            String table, Binding expected, List<ValidationKeyBinding.Component> keys, boolean fullColumns,
            Runnable requireCurrent, ExecutorService query, ExecutorService decode, int capacity,
            ValidationValues.Limits rowLimits,int nativeFieldLimit) {
        return scan(connection, artifact, configurationHash, table, expected, keys, fullColumns,
                requireCurrent, query, decode, capacity, rowLimits, nativeFieldLimit, false);
    }

    /** Recheck the saved complete model while still requesting only the columns needed for a key comparison. */
    public static ValidationReadHandle scan(ConnectionConfig connection, ConnectorRef artifact, String configurationHash,
            String table, Binding expected, List<ValidationKeyBinding.Component> keys, boolean fullColumns,
            Runnable requireCurrent, ExecutorService query, ExecutorService decode, int capacity,
            ValidationValues.Limits rowLimits, int nativeFieldLimit, boolean completeModel) {
        return scan(connection, artifact, configurationHash, table, expected, keys, fullColumns ? Columns.ALL : Columns.KEYS,
                requireCurrent, query, decode, capacity, rowLimits, nativeFieldLimit, true, completeModel);
    }

    /** Include the native document identity without treating it as a homogeneous business key or sort column. */
    public static List<String> targetIdentityFields(ConnectorRef artifact, List<String> keys) {
        if (!supportsNativeObjectIds(artifact) || keys.contains("_id")) return List.copyOf(keys);
        var projection = new ArrayList<>(keys);
        projection.add("_id");
        return List.copyOf(projection);
    }

    public static ValidationReadHandle scanTargetIdentity(ConnectionConfig connection, ConnectorRef artifact,
            String configurationHash, String table, Binding expected, List<ValidationKeyBinding.Component> keys,
            Runnable requireCurrent, ExecutorService query, ExecutorService decode, int capacity,
            ValidationValues.Limits rowLimits) {
        return scan(connection, artifact, configurationHash, table, expected, keys, Columns.TARGET_IDENTITY,
                requireCurrent, query, decode, capacity, rowLimits, POSTGRES_NATIVE_FIELDS, true);
    }

    private enum Columns { ALL, KEYS, TARGET_IDENTITY }

    private static ValidationReadHandle scan(ConnectionConfig connection, ConnectorRef artifact, String configurationHash,
            String table, Binding expected, List<ValidationKeyBinding.Component> keys, Columns columns,
            Runnable requireCurrent, ExecutorService query, ExecutorService decode, int capacity,
            ValidationValues.Limits rowLimits, int nativeFieldLimit, boolean requireTextModel) {
        return scan(connection, artifact, configurationHash, table, expected, keys, columns,
                requireCurrent, query, decode, capacity, rowLimits, nativeFieldLimit, requireTextModel, false);
    }

    private static ValidationReadHandle scan(ConnectionConfig connection, ConnectorRef artifact, String configurationHash,
            String table, Binding expected, List<ValidationKeyBinding.Component> keys, Columns columns,
            Runnable requireCurrent, ExecutorService query, ExecutorService decode, int capacity,
            ValidationValues.Limits rowLimits, int nativeFieldLimit, boolean requireTextModel, boolean completeModel) {
        if(nativeFieldLimit<1||nativeFieldLimit>POSTGRES_NATIVE_FIELDS)throw new IllegalArgumentException("invalid native field bound");
        inputs(connection,artifact,configurationHash); var confirmed=List.copyOf(keys); var fields=fields(confirmed);
        List<String> projection = switch (columns) {
            case ALL -> List.of();
            case KEYS -> fields;
            case TARGET_IDENTITY -> targetIdentityFields(artifact, fields);
        };
        return deferred(table,query,decode,submit->PdkValidationSession.scan(connection.connectorId(),artifact,connection.settings(),expected.codecBinding(),
                new PdkValidationSession.Scan(table,fields,projection,Math.min(capacity,64),completeModel),
                (model,codecs)->decoder(model,codecs,artifact,configurationHash,expected,confirmed,rowLimits,requireTextModel),
                requireCurrent,submit,decode,capacity,rowLimits,nativeFieldLimit));
    }

    /** One native equality lookup in physical row order. No scan fallback or key reconstruction. */
    public static ValidationReadHandle relation(ConnectionConfig connection, ConnectorRef artifact, String configurationHash,
            String table, Binding expected, List<ValidationKeyBinding.Component> physical,
            List<ValidationKeyBinding.Component> lookup, ValidationKey parent, Runnable guard,
            ExecutorService query, ExecutorService decode, int capacity, ValidationValues.Limits limits) {
        inputs(connection,artifact,configurationHash);
        var bounded = boundedConnection(connection, artifact, RELATION_RESULT_BYTES);
        var identity = List.copyOf(physical);
        var fields = fields(lookup);
        var match = new ValidationKeyBinding("relation-match",lookup,Set.of(),limits);
        var request = new PdkValidationSession.Lookup(table,fields(identity),List.of(),Math.min(64,capacity),match,parent);
        return deferred(table,query,decode,submit -> PdkValidationSession.lookup(connection.connectorId(),artifact,
                bounded.settings(),expected.codecBinding(),request,(model,codecs) ->
                        relationOrder(artifact, table, identity, limits,
                                decoder(model,codecs,artifact,configurationHash,expected,identity,limits,true)),
                (model,codecs,key) -> {
                    var values = new LinkedHashMap<String,Object>();
                    for (int i = 0; i < fields.size(); i++) {
                        String field = fields.get(i);
                        var column = model.getNameFieldMap().get(field);
                        if (column == null) throw codecs.unavailable(field);
                        var part = key.parts().get(i);
                        var type = column.getTapType();
                        if (part.kind() == ValidationKey.Kind.EXACT_NUMBER && type instanceof io.tapdata.entity.schema.type.TapNumber)
                            {
                            // The PDK numeric carrier is a Double. Preserve the exact native domain instead.
                            var number = (java.math.BigDecimal) part.value();
                            switch (PdkTypeMapping.resolve(type).type()) {
                                case INT64 -> {
                                    try { values.put(field,number.longValueExact()); }
                                    catch (ArithmeticException outside) { throw codecs.unavailable(field); }
                                }
                                case DECIMAL -> values.put(field,number);
                                default -> throw codecs.unavailable(field);
                            }
                        }
                        else if (part.kind() == ValidationKey.Kind.TEXT && type instanceof io.tapdata.entity.schema.type.TapString
                                && match.components().get(i).logicalTypes().equals(Set.of("text")))
                            values.put(field,new io.tapdata.entity.schema.value.TapStringValue((String)part.value()));
                        else throw codecs.unavailable(field);
                    }
                    return values;
                },guard,submit,decode,capacity,limits));
    }

    // One decoder spans every page of this lookup. Equal identities may be real duplicates.
    static PdkValidationCursor.Decoder relationOrder(ConnectorRef artifact, String table,
            List<ValidationKeyBinding.Component> identity, ValidationValues.Limits limits,
            PdkValidationCursor.Decoder decoder) {
        if (!boundedPostgresPages(artifact) || identity.stream().anyMatch(component ->
                component.domain() != ValidationKey.Kind.EXACT_NUMBER
                        || component.numericPolicy() != ValidationKeyBinding.NumericPolicy.EXACT_ONLY)) return decoder;
        var order = new ValidationKeyBinding("relation-order", identity, Set.of(), limits);
        return new PdkValidationCursor.Decoder() {
            private ValidationKey previous;

            @Override public ValidationValues.Row decode(Map<String, Object> raw) {
                var row = decoder.decode(raw);
                if (order.read(row) instanceof ValidationKeyBinding.Bound current) {
                    if (previous != null && previous.compareTo(current.key()) > 0)
                        throw new TapstateException(ValidationError.READ_PROTOCOL_VIOLATION, Map.of("table", table), null);
                    previous = current.key();
                }
                return row;
            }
        };
    }

    /**
     * Independently reads the complete table and selects this logical key after its own codecs.
     * No generic inverse from logical values to native predicates is assumed. Each root pays for a
     * complete reread, including nonmatching rows and the tail; the caller must admit that workload.
     */
    public static ValidationReadHandle lookup(ConnectionConfig connection, ConnectorRef artifact, String configurationHash,
            String table, Binding expected, List<ValidationKeyBinding.Component> keys, ValidationKey logicalKey,
            boolean fullColumns, Runnable requireCurrent, ExecutorService query, ExecutorService decode, int capacity,
            ValidationValues.Limits rowLimits) {
        inputs(connection,artifact,configurationHash); var confirmed=List.copyOf(keys);
        var binding=new ValidationKeyBinding("pdk-logical-lookup",confirmed,Set.of(),rowLimits);
        Objects.requireNonNull(logicalKey);
        if(confirmed.size()!=logicalKey.parts().size())throw invalid("lookupKeyArity");
        for(int index=0;index<confirmed.size();index++)
            if(confirmed.get(index).domain()!=logicalKey.parts().get(index).kind())throw invalid("lookupKeyDomain");
        // The confirmed logical key is checked after the connector's conversion.
        var reader=scan(connection,artifact,configurationHash,table,expected,confirmed,fullColumns ? Columns.ALL : Columns.KEYS,
                requireCurrent,query,decode,capacity,rowLimits,POSTGRES_NATIVE_FIELDS,false);
        return new ManagedRead(){
            private final ValidationFailureLatch failure=new ValidationFailureLatch();
            private final AtomicReference<Row> failedRelease=new AtomicReference<>();
            private long delivered;
            @Override public Optional<Row> next(){
                throwFailure();Row held=null;
                try{
                    while(true){
                        requireCurrent.run(); var next=reader.next();
                        if(next.isEmpty()){requireCurrent.run();return next;}
                        held=next.orElseThrow(); var row=held;
                        var actual=binding.read(row.values());
                        if(actual instanceof ValidationKeyBinding.Invalid invalid)
                            throw new TapstateException(ValidationError.INCOMPATIBLE_KEY,
                                    Map.of("component",invalid.problems().getFirst().component()),null);
                        if(logicalKey.equals(((ValidationKeyBinding.Bound)actual).key())){
                            requireCurrent.run();
                            if(delivered==Long.MAX_VALUE)throw invalid("lookupOrdinal");
                            long ordinal=delivered++;
                            var result=Optional.<Row>of(new Row(){
                                @Override public long ordinal(){return ordinal;}
                                @Override public ValidationValues.Row values(){return row.values();}
                                @Override public void close(){row.close();}
                            });
                            held=null;return result;
                        }
                        held=null;
                        try{row.close();}catch(RuntimeException|Error cleanup){failedRelease.set(row);throw cleanup;}
                    }
                }catch(RuntimeException|Error primary){
                    record(primary);
                    if(held!=null)try{held.close();}catch(RuntimeException|Error cleanup){failedRelease.set(held);record(cleanup);}
                    try{reader.close();}catch(RuntimeException|Error cleanup){record(cleanup);}
                    throwFailure();throw new IllegalStateException("failed lookup has no diagnosis");
                }
            }
            @Override public void close(){
                Throwable cleanupFailure=null;
                var pending=failedRelease.get();
                if(pending!=null)try{pending.close();failedRelease.compareAndSet(pending,null);}
                catch(RuntimeException|Error cleanup){record(cleanup);cleanupFailure=cleanup;}
                try{reader.close();}catch(RuntimeException|Error cleanup){record(cleanup);cleanupFailure=cleanup;}
                if(cleanupFailure!=null)throwFailure();
            }
            @Override public CompletionStage<Void> workersExited(){return reader.workersExited();}
            @Override public CompletionStage<Void> rowsReleased(){return reader.rowsReleased();}
            @Override public CompletionStage<Void> cleanupCompleted(){return PdkValidationReads.cleanupCompleted(reader);}
            private void record(Throwable reported){failure.record(reported);ValidationFailureLatch.addContext(failure.get(),reported);}
            private void throwFailure(){if(failure.get() instanceof Error fatal)throw fatal;if(failure.get() instanceof RuntimeException failed)throw failed;}
        };
    }

    public static long decodingWorkBytes(ValidationValues.Limits rowLimits){return PdkValidationRows.workReservationBytes(rowLimits);}

    public static boolean supportsNativeObjectIds(ConnectorRef artifact) {
        return PdkBsonDecimal.usesBsonModel(artifact.className());
    }

    private static PdkValidationCursor.Decoder decoder(TapTable model, PdkValidationCodecs codecs,
            ConnectorRef artifact, String configurationHash, Binding expected,
            List<ValidationKeyBinding.Component> keys, ValidationValues.Limits rowLimits, boolean requireTextModel) {
        requireModel(model,artifact,configurationHash,expected,"beforeQuery");
        var portableTextFields=new java.util.HashSet<String>();
        for(var component:keys){
            String field=component.path().getFirst();var actual=model.getNameFieldMap().get(field);
            if(actual==null||actual.getTapType()==null||actual.getTapType().getClass()==TapRaw.class)
                throw unsupported(field,"key-model-unknown");
            if(component.domain()==ValidationKey.Kind.TEXT&&component.logicalTypes().equals(Set.of("text"))){
                if(requireTextModel && !(actual.getTapType() instanceof io.tapdata.entity.schema.type.TapString))
                    throw unsupported(field,"key-model-unknown");
                portableTextFields.add(field);
                continue;
            }
            boolean nativeId=supportsNativeObjectIds(artifact)&&actual.getDataType()!=null
                    &&actual.getDataType().replace("_","").equalsIgnoreCase("OBJECTID");
            boolean idDomain=component.domain()==ValidationKey.Kind.TEXT&&component.logicalTypes().equals(Set.of("object-id"));
            if(nativeId!=idDomain)
                throw unsupported(field,"native-object-id-key-domain");
        }
        var decoder=new PdkValidationRows(model,codecs,path->path.size()==1&&portableTextFields.contains(path.getFirst())
                ?PdkValidationRows.Rule.PORTABLE_TEXT:PdkValidationRows.Rule.AUTO,rowLimits,
                PdkBsonDecimal.usesBsonModel(artifact.className()), ModelScope.forSavedVersion(expected.modelVersion()));
        String currentModel=PdkValidationModelVersion.of(model,artifact);
        return raw->{
            requireCurrentModel(model,artifact,currentModel,"beforeRow");
            var row=decoder.decode(raw);
            for(var component:keys){
                var value=row.fields().get(component.path().getFirst());
                if(value instanceof ValidationValues.Typed typed&&typed.logicalType().equals("object-id")
                        &&!component.logicalTypes().equals(Set.of("object-id")))
                    throw unsupported(component.path().getFirst(),"native-object-id-key-domain");
            }
            requireCurrentModel(model,artifact,currentModel,"afterRow");
            return row;
        };
    }

    private static void requireModel(TapTable model, ConnectorRef artifact, String configurationHash, Binding expected,String phase){
        String actual=ModelScope.forSavedVersion(expected.modelVersion()).version(model,artifact);
        if(!actual.equals(expected.modelVersion()))throw invalid("modelChanged."+phase+"."+model.getId());
        if(!PdkValidationModelVersion.codecBinding(artifact,configurationHash,actual)
                .equals(expected.codecBinding()))throw invalid("codecChanged."+phase+"."+model.getId());
    }

    private static void requireCurrentModel(TapTable model,ConnectorRef artifact,String expected,String phase){
        if(!PdkValidationModelVersion.of(model,artifact).equals(expected))throw invalid("modelChanged."+phase+"."+model.getId());
    }

    private static List<String> fields(List<ValidationKeyBinding.Component> keys){
        Objects.requireNonNull(keys);
        if(keys.isEmpty()||keys.size()>32)throw invalid("keys");
        var fields=new ArrayList<String>();
        for(var component:keys){
            if(component.path().size()!=1||!component.path().getFirst().matches("[A-Za-z_][A-Za-z0-9_]*"))
                throw unsupported("key","native-field-syntax");
            if(component.logicalTypes().contains("object-id")
                    &&(component.domain()!=ValidationKey.Kind.TEXT||!component.logicalTypes().equals(Set.of("object-id"))))
                throw unsupported(component.path().getFirst(),"native-object-id-key-domain");
            fields.add(component.path().getFirst());
        }
        if(fields.stream().distinct().count()!=fields.size())throw invalid("duplicateKeys");
        return List.copyOf(fields);
    }

    private static void inputs(ConnectionConfig connection,ConnectorRef artifact,String configurationHash){
        Objects.requireNonNull(connection);Objects.requireNonNull(artifact);
        if(artifact.contentHash()==null||!artifact.contentHash().matches("[a-f0-9]{64}")
                ||configurationHash==null||!configurationHash.matches("[a-f0-9]{64}"))throw invalid("artifactOrConfigurationIdentity");
    }

    /** Handoff precedes submission, including an executor that starts work and then throws. */
    private interface Startable extends ManagedRead { void start(); }
    private static Startable deferred(String table,ExecutorService query,ExecutorService decode,
            Function<ExecutorService,ValidationReadHandle> construct){
        if(query==decode)throw new IllegalArgumentException("query and decoding require distinct executors");
        Objects.requireNonNull(decode);
        var gate=new DeferredSubmission(query);
        var reader=construct.apply(gate);
        return new Startable(){
            private final ValidationFailureLatch failure=new ValidationFailureLatch();
            @Override public void start(){
                throwFailure();
                try { gate.start(); }
                catch (RuntimeException | Error failed) { reject(failed); }
            }
            @Override public Optional<Row> next(){
                start();
                try{return reader.next();}
                catch(RuntimeException|Error reported){reject(reported);throw reported;}
            }
            private void reject(Throwable reported) {
                    record(reported instanceof RejectedExecutionException
                            ?new TapstateException(ValidationError.READ_FAILED,Map.of("table",table),reported):reported);
                    try{reader.close();}catch(RuntimeException|Error cleanup){record(cleanup);}
                    throwFailure();
            }
            @Override public void close(){
                gate.cancel();
                try{reader.close();}catch(RuntimeException|Error cleanup){record(cleanup);throwFailure();}
            }
            @Override public CompletionStage<Void> workersExited(){return reader.workersExited();}
            @Override public CompletionStage<Void> rowsReleased(){return reader.rowsReleased();}
            @Override public CompletionStage<Void> cleanupCompleted(){return PdkValidationReads.cleanupCompleted(reader);}
            private void record(Throwable reported){failure.record(reported);ValidationFailureLatch.addContext(failure.get(),reported);}
            private void throwFailure(){if(failure.get() instanceof Error fatal)throw fatal;if(failure.get() instanceof RuntimeException failed)throw failed;}
        };
    }

    private static final class DeferredSubmission extends AbstractExecutorService {
        private final ExecutorService actual;
        private Runnable pending;
        private boolean started,closed;
        DeferredSubmission(ExecutorService actual){this.actual=Objects.requireNonNull(actual);}
        @Override public synchronized void execute(Runnable command){
            if(pending!=null||started||closed)throw new IllegalStateException("independent read submitted more than once");
            pending=Objects.requireNonNull(command);
        }
        void start(){
            Runnable command;
            synchronized(this){
                if(started||closed)return;
                started=true;command=Objects.requireNonNull(pending,"prepared independent submission");pending=null;
            }
            actual.execute(command);
        }
        synchronized void cancel(){closed=true;pending=null;}
        // This view never owns or shuts down the admitted executor.
        @Override public void shutdown(){throw new UnsupportedOperationException();}
        @Override public List<Runnable> shutdownNow(){throw new UnsupportedOperationException();}
        @Override public synchronized boolean isShutdown(){return closed;}
        @Override public boolean isTerminated(){return false;}
        @Override public boolean awaitTermination(long timeout,TimeUnit unit){throw new UnsupportedOperationException();}
    }
    private static TapstateException invalid(String field){return new TapstateException(ValidationError.INVALID_CONTRACT,Map.of("field","pdkRead."+field),null);}
    private static TapstateException unsupported(String field,String rule){return new TapstateException(ValidationError.RULE_UNSUPPORTED,
            Map.of("node","independent-pdk-reader","field",field,"rule",rule),null);}
}
