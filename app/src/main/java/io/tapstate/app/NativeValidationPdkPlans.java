package io.tapstate.app;

import io.tapstate.adapters.pdk.ConnectorProvisioner;
import io.tapstate.adapters.pdk.ConnectorRef;
import io.tapstate.adapters.pdk.PdkValidationCounts;
import io.tapstate.adapters.pdk.PdkValidationReads;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.ValidationReadHandle;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.validation.*;
import io.tapstate.runtime.engine.validation.ValidationCountScan;
import io.tapstate.runtime.engine.validation.ValidationLocalBudget;
import io.tapstate.spi.store.ConnectionConfig;
import java.time.Clock;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;

/** Independent PDK plans over the original saved closure; no production connector or state is borrowed. */
final class NativeValidationPdkPlans implements NativeValidationFullJob.Factory {
    private static final long COUNT_WORK_BYTES=16L*1024*1024;
    private final ConnectorProvisioner provisioner;
    private final Clock clock;
    NativeValidationPdkPlans(ConnectorProvisioner provisioner,Clock clock){
        this.provisioner=Objects.requireNonNull(provisioner);this.clock=Objects.requireNonNull(clock);
    }
    @Override public NativeValidationFullJob.Plan prepare(NativeValidationOwnerReservations.Reservation original){
        original.requireReserved();var spec=original.spec();
        if(spec.mode()!=ValidationMode.FULL)throw invalid("mode");
        var saved=Objects.requireNonNull(original.declarations,"saved declarations");
        if(saved.original().task().settings().full().maxConcurrentTables()!=1)throw invalid("tableConcurrency");
        var declarations=ValidationDirectMappings.declare(saved);var artifacts=new LinkedHashMap<String,ConnectorRef>();
        var resolved=new HashMap<String,ConnectorRef>();long metadataBytes=0;
        var sources=new LinkedHashMap<String,SourceResource>();
        for(var declared:declarations) {
            sources.put(declared.source().id(),declared.source());
            sources.put(declared.target().id(),declared.target());
            var op=declared.mapping().operator();
            if(op!=null)for(var branch:op.branches())sources.computeIfAbsent(branch.table().sourceId(),
                    id->StoredArtifacts.requireSource(saved.artifacts(),id));
            if(op!=null)for(var relation:op.relations())sources.computeIfAbsent(relation.source().sourceId(),
                    id->StoredArtifacts.requireSource(saved.artifacts(),id));
        }
        for(var source:sources.values()){
            if(artifacts.containsKey(source.id()))continue;
            var known=resolved.get(source.connector());
            if(known!=null){artifacts.put(source.id(),known);continue;}
            original.requireReserved();var selected=Objects.requireNonNull(provisioner.resolve(source.connector()),"connector reference");
            if(selected.contentHash()==null)throw invalid("artifactIdentity");
            var retained=Objects.requireNonNull(provisioner.resolve(source.connector(),selected.contentHash()),"retained connector");
            if(!selected.contentHash().equals(retained.contentHash()))throw invalid("artifactIdentity");
            metadataBytes+=512L+2L*retained.className().length()+(retained.spec()==null?0:2L*retained.spec().length());
            for(var path:retained.classpath())metadataBytes+=128L+2L*path.toString().length();
            if(metadataBytes>4L*1024*1024)throw new TapstateException(ValidationError.VALUE_LIMIT_EXCEEDED,
                    Map.of("limit","validation.connectorMetadata"),null);
            original.requireReserved();resolved.put(source.connector(),retained);artifacts.put(source.id(),retained);
        }
        original.requireReserved();return spec.method()==ValidationMethod.COUNT
                ?new Counts(original,saved,declarations,Map.copyOf(artifacts))
                :new NativeValidationPdkRows(original,saved,declarations,Map.copyOf(artifacts),clock);
    }

    private final class Counts implements NativeValidationFullJob.Plan {
        private final NativeValidationOwnerReservations.Reservation original;
        private ValidationSavedDeclarations saved;
        private Map<String,ConnectorRef> artifacts;
        private List<ValidationDirectMappings.Declared> declarations;
        private final List<ValidationCountScan.Mapping> mappings;
        private final String nodeId;
        private final Set<Owned> owned=new HashSet<>();
        private final Map<String,ValidationLinearRules> programs;
        private final java.util.concurrent.atomic.AtomicReference<ValidationReadHandle> scan = new java.util.concurrent.atomic.AtomicReference<>();
        private final java.util.concurrent.atomic.AtomicReference<ValidationReadHandle> child=new java.util.concurrent.atomic.AtomicReference<>();
        private final Map<String,ValidationReplay> replays=new HashMap<>();
        private final Map<String,ValidationNestedProgram> nests = new HashMap<>();
        private final Set<ValidationReadHandle> unionReaders=java.util.concurrent.ConcurrentHashMap.newKeySet();
        private final AtomicBoolean reading=new AtomicBoolean();
        private volatile boolean closed;
        Counts(NativeValidationOwnerReservations.Reservation original,ValidationSavedDeclarations saved,
                List<ValidationDirectMappings.Declared> declarations,Map<String,ConnectorRef> artifacts){
            this.original=original;this.saved=saved;this.artifacts=artifacts;this.declarations=declarations;
            programs = ValidationOperatorProgram.compile(saved, artifacts);
            nodeId=original.resources().budget().identity().owner().nodeId();
            var compiled=new ArrayList<ValidationCountScan.Mapping>();
            for(int index=0;index<declarations.size();index++){
                int selected=index;var id=declarations.get(index).mapping().mappingId();
                var mapping=declarations.get(index).mapping();
                var output=saved.mapping(id);
                var nest = ValidationSelectedDeclarations.nestRoute(output);
                if (!saved.countRanges.containsKey(id) && (ValidationNestExpansion.shape(nest)
                        || nest.stream().anyMatch(step -> step.body() instanceof io.tapstate.core.model.TransformBody.Filter)))
                    nests.put(id, new ValidationNestedProgram(saved, mapping));
                if(mapping.operator()!=null && mapping.operator().source().strategy()==ValidationOperatorBinding.Strategy.ORDERED_SCAN && !programs.containsKey(id) && ValidationReplay.needed(output))replays.put(id,new ValidationReplay(output,
                        mapping.operator().source().physicalKey().stream().map(field->field.path().getFirst()).toList(),mapping.source().table(),this::require,ValidationOperatorProgram.jsonExpansions(mapping.operator()),
                        declarations.get(index).source().connector(), mapping.target().table()));
                compiled.add(new ValidationCountScan.Mapping(id,guard->read(selected,true,guard),guard->read(selected,false,guard)));
            }
            mappings=List.copyOf(compiled);
        }
        @Override public List<ValidationCountScan.Mapping> counts(){return mappings;}
        private void require(){
            if(closed)throw cancelled();original.requireReserved();if(closed)throw cancelled();
        }
        private ValidationCountScan.Scalar read(int index,boolean source,Runnable guard){
            require();guard.run();
            var mapping=declarations.get(index).mapping();
            if(!source || mapping.operator()==null || mapping.operator().branches().isEmpty())
                return readSingle(index,source,guard,null);
            var begin=clock.instant();
            long count;
            var op=mapping.operator();
            if(op.source().strategy()==ValidationOperatorBinding.Strategy.NATIVE_COUNT){
                count=readSingle(index,true,guard,null).count();
                for(var branch:op.branches())count=ValidationOperatorScan.add(count,readSingle(index,true,guard,branch.table()).count());
            }else{
                if(!reading.compareAndSet(false,true))throw invalid("concurrentRead");
                try{count=unionCount(mapping,declarations.get(index).sync().writeMode(),guard);}
                finally{reading.set(false);clearDrainedMetadata();}
            }
            return new ValidationCountScan.Scalar(mapping.source(),count,new ValidationCheckEvent.ReadBoundary(
                    UUID.randomUUID().toString(),"union-count-v1",begin,clock.instant()));
        }
        private long unionCount(ValidationTaskSpec.Mapping mapping,io.tapstate.core.model.WriteMode mode,Runnable guard){
            var inputs=new ArrayList<ValidationUnionRows.Input>();
            var refs=new ArrayList<ValidationOperatorBinding.Branch>();
            refs.add(new ValidationOperatorBinding.Branch(mapping.source(),mapping.operator().source()));
            refs.addAll(mapping.operator().branches());
            Runnable active=()->{require();guard.run();};
            var allocation=original.resources();
            long bytes=0;
            for(var ref:refs)bytes=Math.addExact(bytes,NativeValidationPdkRows.rowReadBytes(artifacts.get(ref.table().sourceId())));
            var envelope=allocation.budget().envelope();
            long needed=bytes+12L*1024*1024;
            if(needed>envelope.bytes())allocation.growTo(new ValidationLocalBudget.Amount(needed,envelope.workers(),
                    envelope.connections(),envelope.reads()),1);
            try(var lease=allocation.budget().reserve(new ValidationLocalBudget.Amount(bytes,2*refs.size(),refs.size(),refs.size()))){
                var failure = new ValidationFailureLatch();
                long count = 0;
                try {
                    for(var ref:refs){
                        active.run();
                        var table=ref.table();
                        var resource=StoredArtifacts.requireSource(saved.artifacts(),table.sourceId());
                        var artifact=artifacts.get(table.sourceId());
                        var filter = saved.unionFilter(mapping.mappingId(), table);
                        var key=new ValidationKeyBinding("union",ref.read().physicalKey(),Set.of(),ValidationOperatorProgram.ROW);
                        var handle=PdkValidationReads.scan(NativeValidationPdkRows.rowConnection(resource,artifact),artifact,
                                CanonicalHash.of(resource),table.table(),new PdkValidationReads.Binding(table.modelVersion(),table.codecBinding()),
                                key.components(),filter != null,active,allocation.queryExecutor(),allocation.decodeExecutor(),2,
                                ValidationOperatorProgram.ROW, PdkValidationReads.POSTGRES_NATIVE_FIELDS, true);
                        unionReaders.add(handle);
                        inputs.add(new ValidationUnionRows.Input(table,key,handle,filter));
                    }
                    count = ValidationUnionRows.count(inputs, mode, active);
                } catch (RuntimeException | Error failed) {
                    failure.record(failed);
                } finally {
                    drainUnionReaders(failure, inputs.size() < refs.size());
                }
                if (failure.get() instanceof Error fatal) throw fatal;
                if (failure.get() instanceof RuntimeException failed) throw failed;
                if (failure.get() != null) throw new java.util.concurrent.CompletionException(failure.get());
                return count;
            }
        }

        private void drainUnionReaders(ValidationFailureLatch failure, boolean incompleteSetup) {
            try {
                // A complete set transfers to ValidationUnionRows.count, which closes every input.
                if (incompleteSetup) {
                    for (var reader : unionReaders) {
                        try { reader.close(); }
                        catch (RuntimeException | Error cleanup) { recordCleanup(failure, cleanup); }
                    }
                }
                for (var reader : unionReaders) {
                    try {
                        java.util.concurrent.CompletableFuture.allOf(reader.workersExited().toCompletableFuture(),
                                reader.rowsReleased().toCompletableFuture(), PdkValidationReads.cleanupCompleted(reader).toCompletableFuture()).join();
                    } catch (RuntimeException | Error cleanup) {
                        recordCleanup(failure, cleanup);
                    }
                }
            } finally {
                unionReaders.clear();
            }
        }

        private static void recordCleanup(ValidationFailureLatch failure, Throwable cleanup) {
            var cause = cleanup instanceof java.util.concurrent.CompletionException && cleanup.getCause() != null
                    ? cleanup.getCause() : cleanup;
            if (!failure.record(cause)) ValidationFailureLatch.addContext(failure.get(), cause);
        }

        private ValidationCountScan.Scalar readSingle(int index,boolean source,Runnable guard,ValidationTaskSpec.Table branch){
            require();guard.run();
            if(!reading.compareAndSet(false,true))throw invalid("concurrentRead");
            Owned current=null;
            try{
                require();var declared=declarations.get(index);var table=branch!=null?branch:source?declared.mapping().source():declared.mapping().target();
                // Every decode owns its nested settings; plugin defaults cannot alter a later mapping.
                SourceResource resource=StoredArtifacts.requireSource(saved.artifacts(),table.sourceId());
                var artifact=artifacts.get(resource.id());
                if(artifact==null)throw invalid("artifactScope");
                var op=declared.mapping().operator();
                var side = op == null ? null : source ? op.source() : op.target();
                if (side != null) {
                    if (side.strategy()==ValidationOperatorBinding.Strategy.ORDERED_SCAN)
                        return scan(resource,artifact,table,side,source?declared.mapping():null,source?replays.get(declared.mapping().mappingId()):null,source?programs.get(declared.mapping().mappingId()):null,
                                source ? ValidationJoinProgram.forCount(saved.join(declared.mapping().mappingId()), op) : null,
                                source ? nests.get(declared.mapping().mappingId()) : null, guard);
                }
                var connection = new ConnectionConfig(resource.id(), resource.connector(), resource.config());
                // Charge the independent context and its work before any native initialization.
                var lease=original.resources().budget().reserve(new ValidationLocalBudget.Amount(COUNT_WORK_BYTES,0,1,1));
                PdkValidationCounts reader=null;
                try{
                    reader=new PdkValidationCounts(connection,artifact,new PdkValidationCounts.Request(table.table()),()->{require();guard.run();});
                    current=new Owned(reader,lease);
                    synchronized(owned){owned.add(current);}
                }catch(RuntimeException|Error failed){
                    if(reader!=null)reader.close();lease.close();throw failed;
                }
                boolean batch = side != null && side.strategy() == ValidationOperatorBinding.Strategy.BATCH_SCAN;
                require();guard.run();var started=clock.instant();long count;
                try {
                    var range = source ? saved.countRanges.get(declared.mapping().mappingId()) : null;
                    count = batch ? reader.countBatch() : range == null ? reader.count() : reader.countRange(range);
                } catch (RuntimeException failed) {
                    if (!reader.drained()) throw failed;
                    throw NativeValidationReportFailure.forTable(failed, source
                            ? ValidationTableFailure.Side.SOURCE : ValidationTableFailure.Side.TARGET);
                }
                require();guard.run();
                return new ValidationCountScan.Scalar(table,count,new ValidationCheckEvent.ReadBoundary(
                        UUID.randomUUID().toString(),batch ? "pdk-batch-count-v1" : "pdk-native-count-v1",started,clock.instant()));
            }finally{
                try{if(current!=null)current.releaseIfDrained();}finally{reading.set(false);clearDrainedMetadata();}
            }
        }
        private ValidationCountScan.Scalar scan(SourceResource resource, ConnectorRef artifact, ValidationTaskSpec.Table table,
                ValidationOperatorBinding.Side side, ValidationTaskSpec.Mapping sourceMapping, ValidationReplay replay, ValidationLinearRules program, ValidationJoinProgram join,
                ValidationNestedProgram nest, Runnable guard) {
            Runnable active=()->{require();guard.run();};
            active.run();
            var allocation=original.resources();
            var limits=ValidationOperatorProgram.ROW;
            var key=new ValidationKeyBinding("count-physical",side.physicalKey(),Set.of(),limits);
            var aggregate=sourceMapping==null?null:saved.aggregates.get(sourceMapping.mappingId());
            long bytes=NativeValidationPdkRows.rowReadBytes(artifact);
            var envelope=allocation.budget().envelope();
            long related = join == null && nest == null ? 0
                    : NativeValidationPdkRows.relationReadBytes(sourceMapping.operator().relations(), artifacts);
            long rootScratch = nest == null ? 0 : ValidationNestedProgram.COUNT_SCRATCH_BYTES;
            long required = Math.addExact(bytes, 12L * 1024 * 1024 + related + rootScratch);
            if(required>envelope.bytes())allocation.growTo(new ValidationLocalBudget.Amount(required,
                    envelope.workers(),envelope.connections(),envelope.reads()),1);
            try(var lease=allocation.budget().reserve(new ValidationLocalBudget.Amount(bytes + rootScratch,2,1,1))){
                var begin=clock.instant();
                var readId = UUID.randomUUID().toString();
                var handle=PdkValidationReads.scan(NativeValidationPdkRows.rowConnection(resource,artifact),artifact,
                        CanonicalHash.of(resource),table.table(),new PdkValidationReads.Binding(table.modelVersion(),table.codecBinding()),
                        side.physicalKey(),aggregate!=null || replay!=null || program!=null || join!=null || nest!=null,active,allocation.queryExecutor(),allocation.decodeExecutor(),2,limits);
                scan.set(handle);
                long total = 0;
                var failure = new ValidationFailureLatch();
                try(handle){
                    if(aggregate!=null){
                        var groups=new ValidationAggregateRows(handle,sourceMapping,aggregate,false,active);
                        total=0;
                        for(;;){
                            var next=groups.next();
                            if(next.isEmpty())break;
                            try(var row=next.orElseThrow()){total=ValidationOperatorScan.add(total,1);}
                        }
                    }else if(replay!=null)total=ValidationOperatorScan.fold(handle,key,table.table(),active,row->replay.apply(row).size());
                    else if (nest != null) total = ValidationOperatorScan.fold(handle, key, table.table(), active,
                            nest.count(allocation.budget().identity(), readId, clock, active, (relation,parent) -> lookup(relation,parent,active)));
                    else if(join==null) total=ValidationOperatorScan.count(handle,key,program,table.table(),active);
                    else total=ValidationOperatorScan.fold(handle,key,table.table(),active,row->{
                        var result=join.evaluate(row,(relation,parent)->lookup(relation,parent,active),clock,active,false);
                        return switch(result.disposition()){
                            case INCLUDED -> 1;
                            case EXCLUDED -> 0;
                            case INDETERMINATE -> throw invalid("countParticipation");
                        };
                    });
                } catch (RuntimeException | Error failed) {
                    failure.record(failed);
                } finally {
                    try {
                        java.util.concurrent.CompletableFuture.allOf(handle.workersExited().toCompletableFuture(),
                                handle.rowsReleased().toCompletableFuture(), PdkValidationReads.cleanupCompleted(handle).toCompletableFuture()).join();
                    } catch (java.util.concurrent.CompletionException cleanup) {
                        recordCleanup(failure, cleanup);
                    } finally {
                        scan.compareAndSet(handle, null);
                    }
                }
                if (failure.get() instanceof Error fatal) throw fatal;
                if (failure.get() instanceof RuntimeException failed) throw failed;
                if (failure.get() != null) throw new java.util.concurrent.CompletionException(failure.get());
                active.run();
                return new ValidationCountScan.Scalar(table,total,new ValidationCheckEvent.ReadBoundary(
                        readId,"pdk-ordered-count-v1",begin,clock.instant()));
            }
        }
        private io.tapstate.spi.store.ValidationRowCursor lookup(ValidationOperatorBinding.Relation relation, ValidationKey key, Runnable guard) {
            guard.run();
            var table=relation.source();
            var source=StoredArtifacts.requireSource(saved.artifacts(),table.sourceId());
            var ref=artifacts.get(source.id());
            var allocation=original.resources();
            var lease=allocation.budget().reserve(new ValidationLocalBudget.Amount(NativeValidationPdkRows.relationPageBytes(ref),2,1,1));
            final ValidationReadHandle handle;
            try {
                handle=PdkValidationReads.relation(NativeValidationPdkRows.rowConnection(source,ref),ref,CanonicalHash.of(source),
                        table.table(),new PdkValidationReads.Binding(table.modelVersion(),table.codecBinding()),
                        relation.sourcePhysicalKey(),relation.lookupKey(),key,guard,allocation.queryExecutor(),allocation.decodeExecutor(),
                        NativeValidationPdkRows.RELATION_BATCH,ValidationOperatorProgram.ROW);
            }catch(RuntimeException|Error failed){lease.close();throw failed;}
            child.set(handle);
            return new io.tapstate.spi.store.ValidationRowCursor(){
                @Override public Optional<Row> next(){guard.run();return handle.next();}
                @Override public void close(){
                    try{handle.close();}
                    finally{
                        java.util.concurrent.CompletableFuture.allOf(handle.workersExited().toCompletableFuture(),
                                handle.rowsReleased().toCompletableFuture(),PdkValidationReads.cleanupCompleted(handle).toCompletableFuture())
                                .whenComplete((done,failure)->{child.compareAndSet(handle,null);lease.close();}).join();
                    }
                }
            };
        }

        @Override public void close(){
            closed=true;List<Owned> retiring;synchronized(owned){retiring=List.copyOf(owned);}
            var failed=new ValidationFailureLatch();
            for(var replay:replays.values())try{replay.close();}catch(RuntimeException|Error cleanup){failed.record(cleanup);}
            for(var reader:unionReaders)try{reader.close();}catch(RuntimeException|Error cleanup){failed.record(cleanup);}
            var lookup=child.get();
            if(lookup!=null)try{lookup.close();}catch(RuntimeException|Error cleanup){failed.record(cleanup);}
            var cursor=scan.get();
            if(cursor!=null)try{cursor.close();}catch(RuntimeException|Error cleanup){failed.record(cleanup);}
            for(var value:retiring){
                try{value.reader.close();}catch(RuntimeException|Error cleanup){failed.record(cleanup);ValidationFailureLatch.addContext(failed.get(),cleanup);}
                finally{value.releaseIfDrained();}
            }
            clearDrainedMetadata();
            if(failed.get() instanceof Error fatal)throw fatal;
            if(failed.get() instanceof RuntimeException failure)throw failure;
        }
        @Override public boolean drained(){synchronized(owned){return closed&&!reading.get()&&owned.isEmpty();}}
        private void clearDrainedMetadata(){
            synchronized(owned){
                if(closed&&!reading.get()&&owned.isEmpty()){
                    saved=null;artifacts=Map.of();declarations=List.of();
                }
            }
        }
        private final class Owned {
            final PdkValidationCounts reader;
            final ValidationLocalBudget.Reservation lease;
            Owned(PdkValidationCounts reader,ValidationLocalBudget.Reservation lease){this.reader=reader;this.lease=lease;}
            void releaseIfDrained(){
                if(reader.drained()){
                    synchronized(owned){owned.remove(this);}
                    lease.close();
                }
            }
        }
        private TapstateException cancelled(){return new TapstateException(ValidationError.EXECUTION_CANCELLED,
                Map.of("node",nodeId),null);}
    }
    private static TapstateException invalid(String field){return new TapstateException(ValidationError.INVALID_CONTRACT,Map.of("field","pdkPlan."+field),null);}
}
