package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.sql.*;
import io.tapstate.core.validation.*;
import io.tapstate.runtime.engine.validation.ValidationRelationReader;
import io.tapstate.runtime.engine.validation.ValidationRootReader;
import java.time.Clock;
import java.util.*;

import static io.tapstate.app.ValidationOperatorProgram.ROW;
import static io.tapstate.core.validation.ValidationRelationRows.Disposition.*;

/** Rebuild a fact from current dimension reads. The production mirror is never consulted. */
final class ValidationJoinProgram {
    private final JoinPlan plan;
    private final List<ValidationOperatorBinding.Relation> relations;
    private final Map<String,JoinKind> kinds=new HashMap<>();

    /** A pure LEFT count with no lookups needs only the ordered fact stream. */
    static ValidationJoinProgram forCount(JoinPlan plan, ValidationOperatorBinding binding) {
        if (plan == null) return null;
        if (!binding.relations().isEmpty()) return new ValidationJoinProgram(plan, binding);
        for (var tree = plan.from(); tree instanceof JoinTree.Join join; tree = join.left()) {
            if (join.kind() != JoinKind.LEFT || !(join.right() instanceof JoinTree.Source)) throw invalid("relations");
        }
        return null;
    }

    ValidationJoinProgram(JoinPlan plan, ValidationOperatorBinding binding) {
        this.plan=Objects.requireNonNull(plan);
        relations=binding.relations();
        for (var tree=plan.from();tree instanceof JoinTree.Join join;tree=join.left())
            kinds.put(((JoinTree.Source)join.right()).declared(),join.kind());
        if (kinds.size()!=relations.size()) throw invalid("relations");
    }

    record Result(ValidationRelationRows.Disposition disposition,ValidationValues.Row row,
                  List<ValidationCheckEvent.ReadBoundary> reads,String conflict,long occurrences) {}

    Result evaluate(ValidationValues.Row fact, ValidationNestedProgram.Open open, Clock clock, Runnable guard, boolean project) {
        var sources=new HashMap<String,Map<String,Object>>();
        var reads=new ArrayList<ValidationCheckEvent.ReadBoundary>();
        if (project) sources.put(plan.factSource().name(),values(fact));
        boolean included=true;
        String conflict=null;
        long occurrences=0;
        long bytes=fact.accountedBytes();
        for (var relation:relations) {
            guard.run();
            String alias=relation.source().nodeId();
            var key=new ValidationKeyBinding("join-parent",relation.parentKey(),Set.of(),ROW).read(fact);
            ValidationValues.Row only=null;
            long matches=0;
            if (key instanceof ValidationKeyBinding.Bound bound) {
                var started=clock.instant();
                try(var cursor=open.read(relation,bound.key())) {
                    for(;;) {
                        guard.run();
                        var next=cursor.next();
                        if(next.isEmpty())break;
                        try(var row=next.orElseThrow()) {
                            if(row.ordinal()!=matches) throw invalid("ordinal");
                            matches=ValidationOperatorScan.add(matches,1);
                            only=matches==1?row.values():null;
                        }
                    }
                }
                reads.add(new ValidationCheckEvent.ReadBoundary(UUID.randomUUID().toString(),"join-equality-v1",started,clock.instant()));
            } else if (((ValidationKeyBinding.Invalid)key).problems().stream().anyMatch(problem ->
                    problem.kind() != ValidationKeyBinding.ProblemKind.NULL_COMPONENT
                            && problem.kind() != ValidationKeyBinding.ProblemKind.MISSING_FIELD)) throw invalid("parentKey");
            // COUNT needs only existence after exhausting the lookup. A fact can contribute at most one root.
            if (project && matches>1 && conflict==null) { conflict=alias; occurrences=matches; }
            if (matches==0 && kinds.get(alias)==JoinKind.INNER) included=false;
            if (only!=null && project) {
                bytes+=only.accountedBytes();
                if(bytes>1024*1024)throw new TapstateException(ValidationError.VALUE_LIMIT_EXCEEDED,Map.of("limit","validation.join"),null);
                sources.put(alias,values(only));
            }
        }
        guard.run();
        if(conflict!=null)return new Result(INDETERMINATE,fact,reads,conflict,occurrences);
        if(!included || !project)return new Result(included?INCLUDED:EXCLUDED,fact,reads,null,0);
        var output=new LinkedHashMap<String,Object>();
        for(var field:plan.outputFields()) {
            guard.run();
            output.put(field.name(),Expressions.coerce(Expressions.evaluate(field.from(),sources),field.type()));
        }
        return new Result(INCLUDED,ValidationValues.ownRow(output,ROW),reads,null,0);
    }

    ValidationRootReader.Source classify(ValidationObservation observation, ValidationPhysicalIdentity physical,
            ValidationValues.Row fact,ValidationNestedProgram.Open open, Clock clock,Runnable guard) {
        var result=evaluate(fact,open,clock,guard,true);
        var issues=new ArrayList<ValidationRootCheck.Finding>();
        if(result.conflict()!=null)issues.add(new ValidationRootCheck.Finding(ValidationRootCheck.Kind.SOURCE_CARDINALITY,
                new ValidationRootCheck.Location(observation.root(),List.of(result.conflict())),
                Optional.of(new ValidationRootCheck.Multiplicity(result.occurrences(),true))));
        return new ValidationRootReader.Source(new ValidationRelationReader.Evaluation(result.disposition(),result.row(),Optional.of(physical)),
                issues,new ValidationRootReader.SourceEvidence(observation,result.reads(),List.of()));
    }

    private static Map<String,Object> values(ValidationValues.Row row) {
        var result=new LinkedHashMap<String,Object>();
        row.fields().forEach((name,value)->result.put(name,value instanceof ValidationValues.Typed typed?typed.value():value));
        return result;
    }
    private static TapstateException invalid(String field) {
        return new TapstateException(ValidationError.INVALID_CONTRACT, Map.of("field","join."+field),null);
    }
}
