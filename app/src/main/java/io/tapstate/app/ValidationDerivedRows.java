package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.*;
import io.tapstate.runtime.engine.validation.ValidationOrderedGroups;
import io.tapstate.spi.store.ValidationRowCursor;
import java.util.*;

import static io.tapstate.app.ValidationOperatorProgram.ROW;

/** Emits a bounded set of final rows per physical parent, retaining the parent for diagnostics. */
final class ValidationDerivedRows implements ValidationRowCursor {
    private final ValidationRowCursor input;
    private final ValidationTaskSpec.Table table;
    private final ValidationKeyBinding source;
    private final ValidationKeyBinding result;
    private final ValidationReplay replay;
    private final Runnable guard;
    private Iterator<ValidationValues.Row> pending=Collections.emptyIterator();
    private ValidationKey last;
    private ValidationValues.Row parent;
    private ValidationPhysicalIdentity physical;
    private long consumed,produced;
    ValidationDerivedRows(ValidationRowCursor input,ValidationTaskSpec.Mapping mapping,
                          ValidationReplay replay,Runnable guard) {
        this.input=input;
        table=mapping.source();
        source=new ValidationKeyBinding("physical",mapping.operator().source().physicalKey(),Set.of(),ROW);
        result=new ValidationKeyBinding("projected",mapping.operator().comparisonKey().stream()
                .map(ValidationOperatorBinding.Component::binding).toList(),Set.of(),ROW);
        this.replay=replay;
        this.guard=guard;
    }

    ValidationOrderedGroups.Key key(ValidationValues.Row row) {
        return new ValidationOrderedGroups.Key(comparisonKey(row),physical,parent);
    }

    private ValidationKey comparisonKey(ValidationValues.Row row) {
        if (!(result.read(row) instanceof ValidationKeyBinding.Bound key)) throw protocol();
        return key.key();
    }

    @Override public Optional<Row> next() {
        guard.run();
        while(!pending.hasNext()){
            guard.run();
            var next=input.next();
            if(next.isEmpty())return Optional.empty();
            try(var row=next.orElseThrow()) {
                if(row.ordinal()!=consumed)throw protocol();
                consumed=ValidationOperatorScan.add(consumed,1);
                parent=row.values();
                if(!(source.read(parent) instanceof ValidationKeyBinding.Bound key) || last!=null && last.compareTo(key.key())>=0)
                    throw protocol();
                last=key.key();
                physical=new ValidationPhysicalIdentity(table.sourceId(),table.database(),table.schema(),table.table(),
                        source.components().stream().map(ValidationKeyBinding.Component::path).toList(),last);
                var children = replay.applyForPairing(parent);
                // The element key need not increase with array position. Reuse this parent's
                // bounded replay list only after all position-sensitive operations have run.
                if (replay.pairsByElementKey() && children.size() > 1) {
                    children.sort((left, right) -> {
                        guard.run();
                        return comparisonKey(left).compareTo(comparisonKey(right));
                    });
                }
                pending = children.iterator();
            }
        }
        guard.run();
        long index=produced;
        produced=ValidationOperatorScan.add(produced,1);
        var values=pending.next();
        return Optional.of(new Row(){
            public long ordinal(){return index;}
            public ValidationValues.Row values(){return values;}
            public void close(){ /* Immutable values are charged to the current expansion window. */ }
        });
    }
    @Override public void close(){input.close();}
    private TapstateException protocol(){
        return new TapstateException(ValidationError.READ_PROTOCOL_VIOLATION,Map.of("table",table.table()),null);
    }
}
