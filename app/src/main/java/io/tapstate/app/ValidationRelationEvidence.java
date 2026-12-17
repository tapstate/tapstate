package io.tapstate.app;

import io.tapstate.runtime.probe.ValidationEvaluation;
import java.util.List;

/** Independently observed source-side relationship facts and outstanding preflight checks. */
record ValidationRelationEvidence(List<ValidationEvaluation.Relation> relations, List<ValidationEvaluation.Finding> findings,
                                  boolean incompatibleCondition) {
    ValidationRelationEvidence(List<ValidationEvaluation.Relation> relations, List<ValidationEvaluation.Finding> findings) {
        this(relations, findings, false);
    }

    ValidationRelationEvidence {
        relations=List.copyOf(relations);
        findings=List.copyOf(findings);
    }

    long retainedBytes() {
        long total=256;
        for(var relation:relations){
            var source=relation.source();
            total+=512+textBytes(relation.node(),relation.alias(),relation.parentAlias(),relation.shape(),relation.direction(),
                    source.sourceId(),source.database(),source.schema(),source.table(),source.modelVersion(),source.codecBinding(),source.artifactHash());
            for(var field:relation.path())total+=textBytes(field);
            for(var field:relation.physicalIdentity())total+=textBytes(field);
            for(var field:relation.memberIdentity())total+=textBytes(field);
            for(var pair:relation.lookup())total+=128+textBytes(pair.parentField(),pair.sourceField(),pair.domain());
        }
        for(var finding:findings){
            total+=256+textBytes(finding.code());
            for(var param:finding.params().entrySet())total+=textBytes(param.getKey(),param.getValue());
        }
        return total;
    }

    private static long textBytes(String... values){
        long total=0;
        for(var value:values)if(value!=null)total+=96L+2L*value.length();
        return total;
    }
}
