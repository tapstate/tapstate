package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.AggregateRow;
import io.tapstate.core.dsl.aggregate.*;
import io.tapstate.core.model.RollupFunction;
import io.tapstate.core.validation.*;
import io.tapstate.runtime.engine.validation.ValidationOrderedGroups;
import io.tapstate.spi.store.ValidationRowCursor;
import java.util.*;

import static io.tapstate.app.ValidationOperatorProgram.ROW;

/** Streaming fold. Physical input order is admitted with the full group prefix before opening. */
final class ValidationAggregateRows implements ValidationRowCursor {
    private final ValidationRowCursor input;
    private final ValidationTaskSpec.Table table;
    private final AggregateStepSpec spec;
    private final ValidationKeyBinding identity;
    private final Runnable guard;
    private final boolean values;
    private ValidationKey previous;
    private long consumed,produced;
    private boolean eof;
    private Member pending;
    private Member sample;

    private record Member(ValidationValues.Row raw,ValidationPhysicalIdentity physical,AggregateRow.Evaluated aggregate) {}

    ValidationAggregateRows(ValidationRowCursor input,ValidationTaskSpec.Mapping mapping,AggregateStepSpec spec,
                            boolean values,Runnable guard) {
        this.input=input;
        this.spec=spec;
        this.table=mapping.source();
        this.guard=guard;
        this.values=values;
        identity=new ValidationKeyBinding("aggregate-input",mapping.operator().source().physicalKey(),Set.of(),ROW);
    }

    ValidationOrderedGroups.Key key(ValidationKeyBinding binding,ValidationValues.Row row) {
        if(!(binding.read(row) instanceof ValidationKeyBinding.Bound bound))throw invalid("outputKey");
        return sample==null ? ValidationOrderedGroups.Key.declared(bound.key())
                : new ValidationOrderedGroups.Key(bound.key(),sample.physical(),sample.raw());
    }

    private Member advance() {
        while(!eof){
            guard.run();
            var next=input.next();
            if(next.isEmpty()){eof=true;break;}
            try(var row=next.orElseThrow()){
                if(row.ordinal()!=consumed || !(identity.read(row.values()) instanceof ValidationKeyBinding.Bound key)
                        || previous!=null && previous.compareTo(key.key())>=0)throw invalid("inputOrder");
                consumed=ValidationOperatorScan.add(consumed,1);
                previous=key.key();
                var evaluated=AggregateRow.of(spec,ValidationReplay.plain(row.values().fields()));
                if(evaluated.isEmpty())continue;
                var physical=new ValidationPhysicalIdentity(table.sourceId(),table.database(),table.schema(),table.table(),
                        identity.components().stream().map(ValidationKeyBinding.Component::path).toList(),previous);
                return new Member(row.values(),physical,evaluated.get());
            }
        }
        return null;
    }

    @Override public Optional<Row> next() {
        guard.run();
        if(pending==null)pending=advance();
        if(pending==null && (!spec.global() || produced>0))return Optional.empty();
        sample=pending;
        var group=sample==null?List.of():sample.aggregate().group();
        var fields=spec.fields();
        var states=values?fields.stream().map(field->Aggregates.of(field.function()).init(field.argumentType())).toList()
                :List.<Accumulator>of();
        long distinctBytes=0;
        while(pending!=null && Values.compareKeys(group,pending.aggregate().group())==0){
            guard.run();
            for(int i=0;i<states.size();i++){
                var contribution=pending.aggregate().inputs().get(i);
                if(contribution==null)continue;
                var field=fields.get(i);
                if(field.function()==RollupFunction.COUNT_DISTINCT) {
                    distinctBytes+=256+pending.raw().accountedBytes();
                    if(distinctBytes>4L*1024*1024)throw new TapstateException(ValidationError.VALUE_LIMIT_EXCEEDED,
                            Map.of("limit","validation.aggregateDistinct"),null);
                }
                try{
                    states.get(i).add(new Contribution(contribution.value(),contribution.by(),
                            pending.physical().actualKey().parts().stream().map(ValidationKey.Part::value).toList()));
                }catch(AggregateFailure refused){throw failure(field,refused);}
            }
            pending=advance();
        }
        guard.run();
        var output=new LinkedHashMap<String,Object>();
        if(spec.global())output.put(AggregateStepSpec.GLOBAL_KEY,spec.step());
        else for(int i=0;i<group.size();i++)output.put(spec.groupNames().get(i),group.get(i));
        for(int i=0;i<states.size();i++){
            var field=fields.get(i);
            var state=states.get(i);
            try {
                output.put(field.field(),!state.contributed() && field.defaultValue()!=null ? field.defaultValue()
                        : Values.convert(state.result(),field.convert()));
            }catch(AggregateFailure refused){throw failure(field,refused);}
        }
        var row=ValidationValues.ownRow(output,ROW);
        long index=produced;
        produced=ValidationOperatorScan.add(produced,1);
        return Optional.of(new Row(){
            public long ordinal(){return index;}
            public ValidationValues.Row values(){return row;}
            public void close(){ /* Retained by the bounded ordered group. */ }
        });
    }
    private TapstateException failure(RollupSpec field,AggregateFailure refused){
        var args=new HashMap<>(refused.args());
        args.put("field",field.field());
        args.put("root",spec.step());
        return new TapstateException(refused.code(),args,refused);
    }
    private TapstateException invalid(String field) {
        return new TapstateException(ValidationError.READ_PROTOCOL_VIOLATION,Map.of("table",table.table()+"/"+field),null);
    }
    @Override public void close(){input.close();}
}
