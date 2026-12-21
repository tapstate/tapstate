package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.*;
import io.tapstate.runtime.engine.validation.ValidationOrderedGroups;
import io.tapstate.spi.store.ValidationRowCursor;
import java.util.*;

/** One paid lookahead per branch. Ties are never resolved by choosing a last writer. */
final class ValidationUnionRows implements ValidationRowCursor {
    record Input(ValidationTaskSpec.Table table, ValidationKeyBinding key, ValidationRowCursor cursor,
                 ValidationLinearRules filter) {
        Input(ValidationTaskSpec.Table table, ValidationKeyBinding key, ValidationRowCursor cursor) {
            this(table, key, cursor, null);
        }
    }
    private final List<Input> inputs;
    private final PriorityQueue<Head> heads=new PriorityQueue<>(Comparator.comparing(Head::key));
    private final Runnable guard;
    private final boolean distinct;
    private boolean started,closed;
    private long ordinal;
    private ValidationKey previous;
    private ValidationOrderedGroups.Key current;
    private record Head(Input input,ValidationKey key,ValidationValues.Row row,long offset) {}

    ValidationUnionRows(List<Input> inputs,boolean distinct,Runnable guard) {
        this.inputs=List.copyOf(inputs);
        this.distinct=distinct;
        this.guard=guard;
    }

    static long count(List<Input> inputs,io.tapstate.core.model.WriteMode mode,Runnable guard) {
        var failure = new ValidationFailureLatch();
        long count = 0;
        try (var rows = new ValidationUnionRows(inputs, mode != io.tapstate.core.model.WriteMode.APPEND, guard)) {
            try {
                while (true) {
                    var next = rows.next();
                    if (next.isEmpty()) break;
                    try (var row = next.orElseThrow()) { count = ValidationOperatorScan.add(count, 1); }
                }
            } catch (RuntimeException | Error read) {
                // Record before close so a fatal cleanup error can supersede an ordinary read failure.
                failure.record(read);
            }
        } catch (RuntimeException | Error cleanup) {
            if (!failure.record(cleanup)) ValidationFailureLatch.addContext(failure.get(), cleanup);
        }
        if (failure.get() instanceof Error fatal) throw fatal;
        if (failure.get() instanceof RuntimeException failed) throw failed;
        return count;
    }

    /** Transfer all branches together. Failed group admission must release the cursor immediately. */
    static ValidationOrderedGroups orderedGroups(ValidationUnionRows cursor, long rowBytes, java.time.Clock clock) {
        try {
            return new ValidationOrderedGroups(UUID.randomUUID().toString(), cursor, unused -> cursor.key(), rowBytes, clock);
        } catch (RuntimeException | Error failure) {
            try { cursor.close(); }
            catch (RuntimeException | Error cleanup) { ValidationFailureLatch.addContext(failure, cleanup); }
            throw failure;
        }
    }

    ValidationOrderedGroups.Key key(){return current;}

    private void advance(Input input,ValidationKey prior,long ordinal) {
        while (true) {
            guard.run();
            var delivered = input.cursor().next();
            if (delivered.isEmpty()) return;
            try (var row = delivered.orElseThrow()) {
                if (row.ordinal() != ordinal || !(input.key().read(row.values()) instanceof ValidationKeyBinding.Bound bound)
                        || prior != null && prior.compareTo(bound.key()) >= 0)
                    throw new TapstateException(ValidationError.READ_PROTOCOL_VIOLATION, Map.of("table", input.table().table()), null);
                if (input.filter() != null) {
                    var result = input.filter().evaluate(row.values(), guard);
                    if (result.problem() != null)
                        throw new TapstateException(ValidationError.READ_FAILED, Map.of("table", input.table().table()), null);
                    if (result.disposition() == ValidationRelationRows.Disposition.EXCLUDED) {
                        prior = bound.key();
                        ordinal = ValidationOperatorScan.add(ordinal, 1);
                        continue;
                    }
                }
                heads.add(new Head(input, bound.key(), row.values(), ordinal));
                return;
            }
        }
    }

    @Override public Optional<Row> next() {
        guard.run();
        if(closed)throw new TapstateException(ValidationError.READ_CANCELLED,Map.of("table","union"),null);
        if(!started){started=true;for(var input:inputs)advance(input,null,0);}
        while(!heads.isEmpty()){
            var head=heads.remove();
            advance(head.input(),head.key(),ValidationOperatorScan.add(head.offset(),1));
            if(distinct && head.key().equals(previous))continue;
            previous=head.key();
            var table=head.input().table();
            current=new ValidationOrderedGroups.Key(head.key(),new ValidationPhysicalIdentity(table.sourceId(),table.database(),
                    table.schema(),table.table(),head.input().key().components().stream().map(ValidationKeyBinding.Component::path).toList(),head.key()));
            long index=ordinal;
            ordinal=ValidationOperatorScan.add(ordinal,1);
            return Optional.of(new Row() {
                public long ordinal(){return index;}
                public ValidationValues.Row values(){return head.row();}
                public void close(){ /* The owned row remains in the admitted merge window. */ }
            });
        }
        return Optional.empty();
    }
    @Override public void close(){
        if(closed)return;
        closed=true;
        var failures=new ValidationFailureLatch();
        for(var input:inputs)try{input.cursor().close();}catch(RuntimeException|Error failure){
            if (!failures.record(failure)) ValidationFailureLatch.addContext(failures.get(), failure);
        }
        if(failures.get() instanceof Error fatal)throw fatal;
        if(failures.get() instanceof RuntimeException failure)throw failure;
    }
}
