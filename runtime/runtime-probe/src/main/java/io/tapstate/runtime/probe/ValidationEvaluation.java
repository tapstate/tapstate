package io.tapstate.runtime.probe;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.*;
import io.tapstate.spi.store.ValidationTaskStore;
import java.time.Instant;
import java.util.*;

/** Admitted metadata lease: consumers must finish projection or saving before closing it. */
public abstract class ValidationEvaluation implements AutoCloseable {
    public record Choice(String mappingId,String outputId,String sourceId,String table) {
        public Choice { name(mappingId);name(outputId);name(sourceId);name(table); }
    }
    public record Pair(String source,String target) { public Pair { name(source);name(target); } }
    public record Confirmation(UUID id,List<Pair> fields) {
        public Confirmation {
            if(id==null||fields==null||fields.isEmpty()||fields.size()>ValidationKey.MAX_COMPONENTS)throw invalid("confirmation");
            fields=List.copyOf(fields);var source=new HashSet<String>();var target=new HashSet<String>();
            for(var pair:fields)if(!source.add(pair.source())||!target.add(pair.target()))throw invalid("duplicateKey");
        }
    }
    /** Previous spec is server-loaded, never accepted as a trusted client model. */
    public record Request(ValidationTaskStore.Selection selection,List<Choice> choices,ValidationMethod method,
            Map<String,Confirmation> confirmations,ValidationTaskSpec previous,Instant deadline,boolean inspectMetadata,ValidationMethod previousMethod,
            boolean savedRead) {
        public Request(ValidationTaskStore.Selection selection,List<Choice> choices,ValidationMethod method,
                Map<String,Confirmation> confirmations,ValidationTaskSpec previous,Instant deadline,boolean inspectMetadata,ValidationMethod previousMethod) {
            this(selection,choices,method,confirmations,previous,deadline,inspectMetadata,previousMethod,false);
        }
        public Request(ValidationTaskStore.Selection selection,List<Choice> choices,ValidationMethod method,
                Map<String,Confirmation> confirmations,ValidationTaskSpec previous,Instant deadline) {
            this(selection,choices,method,confirmations,previous,deadline,true,null);
        }
        public Request {
            if(selection==null||method==null||deadline==null||choices==null||choices.isEmpty()||choices.size()>ValidationTaskSpec.MAX_MAPPINGS
                    ||confirmations==null||confirmations.size()>ValidationTaskSpec.MAX_MAPPINGS)throw invalid("request");
            choices=List.copyOf(choices);confirmations=Map.copyOf(confirmations);
            var mappings=new HashSet<String>();var outputs=new HashSet<String>();
            for(var choice:choices){if(!mappings.add(choice.mappingId()))throw invalid("duplicateMapping");outputs.add(choice.outputId());}
            if(!outputs.equals(new HashSet<>(selection.outputIds()))||!mappings.containsAll(confirmations.keySet())
                    ||method==ValidationMethod.COUNT&&!confirmations.isEmpty()
                    ||!confirmations.isEmpty()&&!mappings.equals(confirmations.keySet())
                    ||previous!=null&&!previous.pipelineId().equals(selection.pipelineId()))throw invalid("selection");
        }
    }
    /** Safe metadata projection, with no connector configuration, body values or driver objects. */
    public record Field(String name,String type,String keyDomain,String unavailableReason) {}
    public record Candidate(String origin,List<String> fields,List<String> issues) {
        public Candidate { fields=List.copyOf(fields);issues=List.copyOf(issues); }
    }
    public record Side(String nodeId,String sourceId,String database,String schema,String table,String modelVersion,
            String codecBinding,String countOperation,List<Field> fields,List<Candidate> candidates,boolean pipelineWriteKeyUnknown) {
        public Side { fields=List.copyOf(fields);candidates=List.copyOf(candidates); }
    }
    public enum Readiness { AVAILABLE, KEY_CONFIRMATION_REQUIRED, NOT_CHECKED, UNAVAILABLE, WRITE_DISABLED }
    public record Finding(String code,Map<String,String> params) {
        public Finding { params=Map.copyOf(params); }
    }
    public record RelationInput(String sourceId,String database,String schema,String table,String modelVersion,
                                String codecBinding,String artifactHash) {}
    public record RelationKey(String parentField,String sourceField,String domain) {}
    /** A null source model version marks declared inputs rather than independently observed metadata. */
    public record Relation(String node,String alias,String parentAlias,List<String> path,String shape,String direction,
                           RelationInput source,List<RelationKey> lookup,List<String> physicalIdentity,List<String> memberIdentity) {
        public Relation {
            path=List.copyOf(path);lookup=List.copyOf(lookup);
            physicalIdentity=List.copyOf(physicalIdentity);memberIdentity=List.copyOf(memberIdentity);
        }
    }
    /** Definition provenance for a replay that still requires its own execution gate. */
    public record ReplayRule(String node,String kind,String digest) {}
    /** Registered functions and positively observed index declarations for one physical input. */
    public record Index(List<String> fields, boolean primary) {
        public Index { fields = List.copyOf(fields); }
    }
    public record Input(String role, String sourceId, String database, String schema, String table,
                        String artifactHash, Boolean present, boolean partitionCount, boolean batchCount,
                        boolean batchRead, boolean advancedQuery, boolean indexQuery, List<Index> declaredKeys, String readCandidate) {
        public Input { declaredKeys = List.copyOf(declaredKeys); }
    }
    public record Mapping(String id,Side source,Side target,Readiness readiness,List<Finding> findings,List<Relation> relations,
                          List<ReplayRule> replayRules,List<Input> inputs) {
        public Mapping(String id,Side source,Side target) { this(id,source,target,Readiness.NOT_CHECKED,List.of()); }
        public Mapping(String id,Side source,Side target,Readiness readiness,List<Finding> findings) {
            this(id,source,target,readiness,findings,List.of(),List.of(),List.of());
        }
        public Mapping(String id, Side source, Side target, Readiness readiness, List<Finding> findings,
                       List<Relation> relations, List<ReplayRule> replayRules) {
            this(id, source, target, readiness, findings, relations, replayRules, List.of());
        }
        public Mapping { findings=List.copyOf(findings);relations=List.copyOf(relations);replayRules=List.copyOf(replayRules);inputs=List.copyOf(inputs); }
    }
    public record View(String method,String configurationRevision,String mappingRevision,String fingerprint,List<Mapping> mappings,
            String premise,String conclusionScope,ValidationOperation.Context context) {
        public View { mappings=List.copyOf(mappings); }
    }
    public abstract View view();
    /** Available only after every non-count mapping has explicit, independently checked key confirmation. */
    public abstract Optional<ValidationTaskSpec> comparison();
    public abstract UUID parentGeneration();
    public abstract void requireCurrent();
    @Override public abstract void close();
    private static void name(String value){if(value==null||value.isBlank())throw invalid("identity");ValidationError.fieldName(value,"evaluation.identity");}
    private static TapstateException invalid(String field){return new TapstateException(ValidationError.INVALID_CONTRACT,Map.of("field","evaluation."+field),null);}
}
