package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.ValidationDeclarations;
import io.tapstate.core.model.*;
import io.tapstate.core.validation.ValidationError;
import io.tapstate.core.validation.ValidationTaskSpec;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.spi.store.ValidationTaskStore;
import java.util.*;

/** Server-derived direct physical choices before task creation; no model, key, owner or run is invented. */
final class ValidationSelectedDeclarations {
    record Choice(String mappingId,String outputId,String sourceId,String table,String savedTarget){
        Choice(String mappingId,String outputId,String sourceId,String table){
            this(mappingId,outputId,sourceId,table,null);
        }
        static Choice saved(ValidationTaskSpec.Mapping mapping) {
            return new Choice(mapping.mappingId(), mapping.outputId(), mapping.source().sourceId(),
                    mapping.source().table(), mapping.target().table());
        }
        Choice{identifier(mappingId);identifier(outputId);identifier(sourceId);identifier(table);}
        @Override public String toString(){return "ValidationTableChoice[mapping="+mappingId+"]";}
    }
    private final PipelineResource pipeline;
    private final ValidationTaskStore.DeclarationInputs original;
    private final ReadOnlyArtifactSnapshot artifacts;
    private final List<ValidationDirectMappings.Declared> mappings;
    private final Map<String,ValidationDeclarations.Inspection> inspections;
    private final List<ValidationTaskSpec.Mapping> operatorMappings;
    private ValidationSelectedDeclarations(PipelineResource pipeline, ValidationTaskStore.DeclarationInputs original,ReadOnlyArtifactSnapshot artifacts,
            List<ValidationDirectMappings.Declared> mappings,Map<String,ValidationDeclarations.Inspection> inspections,
            List<ValidationTaskSpec.Mapping> operatorMappings){
        this.pipeline = pipeline;
        this.original=original;this.artifacts=artifacts;this.mappings=mappings;this.inspections=Map.copyOf(inspections);
        this.operatorMappings=List.copyOf(operatorMappings);
    }

    /** The caller owns the admitted metadata frame until all returned declarations and models are released. */
    static ValidationSelectedDeclarations inspect(ValidationTaskStore.DeclarationInputs original,List<Choice> choices){
        return inspect(original,choices,false);
    }

    static ValidationSelectedDeclarations preflight(ValidationTaskStore.DeclarationInputs original,List<Choice> choices){
        return inspect(original,choices,true);
    }

    private static ValidationSelectedDeclarations inspect(ValidationTaskStore.DeclarationInputs original,List<Choice> choices,boolean allowOperatorScope){
        Objects.requireNonNull(original);
        if(choices==null||choices.isEmpty()||choices.size()>ValidationTaskSpec.MAX_MAPPINGS)throw invalid("choices");
        choices=List.copyOf(choices);
        var selected=new HashSet<String>();var identities=new HashSet<String>();
        for(var choice:choices){if(!identities.add(choice.mappingId()))throw invalid("duplicateMapping");selected.add(choice.outputId());}
        if(!selected.equals(new HashSet<>(original.selection().outputIds())))throw invalid("outputSelection");
        var artifacts=ReadOnlyArtifactSnapshot.validation(original,original.managedSource());
        var pipeline=StoredArtifacts.requirePipeline(artifacts,original.selection().pipelineId());
        var resources=new LinkedHashMap<String,Resource>();artifacts.list().forEach(value->resources.put(value.id(),value));
        var inspections=new LinkedHashMap<String,ValidationDeclarations.Inspection>();var required=new HashSet<String>();required.add(pipeline.id());
        long traversal=0;var defaults=ValidationDeclarations.Limits.defaults();
        for(var output:original.selection().outputIds()){
            long remaining=8L*1024*1024-traversal;if(remaining<=0)throw limit();
            var inspection=ValidationDeclarations.inspect(pipeline,resources,ValidationDeclarations.selectedOutput(pipeline,resources,output),
                    new ValidationDeclarations.Limits(defaults.nodes(),defaults.references(),defaults.routes(),defaults.depth(),Math.min(defaults.metadataBytes(),remaining)));
            inspections.put(output,inspection);required.addAll(inspection.requiredResourceIds());
            if(inspection.output().kind()==ValidationDeclarations.OutputKind.VIEW){
                if(original.managedSource()==null)throw invalid("viewStore");
                required.add(original.managedSource());
            }
            traversal+=inspection.accountedMetadataBytes();
        }
        if(!required.equals(original.dependencyHashes().keySet()))throw invalid("dependencyClosure");
        var draft=new ArrayList<ValidationTaskSpec.Mapping>();
        var operators=new ArrayList<ValidationTaskSpec.Mapping>();
        var operatorScopes=new HashSet<List<String>>();
        var byMapping = new LinkedHashMap<String,ValidationDeclarations.Inspection>();
        // A direct-only subset cannot encode a transformed sibling in a legacy definition.
        var selectedOperators = new HashSet<String>();
        if (allowOperatorScope) for (var choice : choices) {
            var output = inspections.get(choice.outputId());
            if (output.routes().stream().anyMatch(route -> !route.steps().isEmpty()
                    && route.source().equals(choice.sourceId()) && choice.table().equals(route.table())))
                selectedOperators.add(choice.outputId());
        }
        for(var choice:choices){
            var inspection=inspections.get(choice.outputId());
            if (selectedOperators.contains(choice.outputId())) inspection = inspection.independentTable(choice.sourceId(), choice.table(), choice.savedTarget());
            byMapping.put(choice.mappingId(),inspection);
            if(!inspection.upstreamSourceIds().contains(choice.sourceId()))throw invalid("sourceScope");
            var source=StoredArtifacts.requireSource(artifacts,choice.sourceId());
            boolean view=inspection.output().kind()==ValidationDeclarations.OutputKind.VIEW;
            var target=StoredArtifacts.requireSource(artifacts,view?original.managedSource():inspection.sync().source());
            String destination=view?ViewTargetResolver.resolve(inspection.view(),target.id()).collection()
                    :syncTable(pipeline, inspection, choice.sourceId(), choice.table(), choice.savedTarget());
            var mapping=new ValidationTaskSpec.Mapping(choice.mappingId(),view?ValidationTaskSpec.OutputKind.VIEW:ValidationTaskSpec.OutputKind.SYNC,
                    choice.outputId(),table(source.id(),source,choice.table()),table(choice.outputId(),target,destination),null);
            if(allowOperatorScope&&(inspection.view()!=null||!inspection.steps().isEmpty())) {
                if(!SourceTableSelection.selectsTableName(source,choice.table()))throw invalid("sourceTableScope");
                if(inspection.pending().isEmpty()&&inspection.routes().stream().noneMatch(route->
                        route.source().equals(choice.sourceId())&&(route.table()==null||route.table().equals(choice.table())))){
                    throw invalid("sourceTableScope");
                }
                requireOutputRoot(inspection,choice,artifacts);
                if(!operatorScopes.add(List.of(choice.outputId(),choice.sourceId(),choice.table())))throw invalid("duplicateOperatorScope");
                operators.add(mapping);
            } else draft.add(mapping);
        }
        var mappings=ValidationDirectMappings.declare(artifacts,pipeline,draft,mapping->byMapping.get(mapping.mappingId()));
        for (var mapping : mappings) {
            if (!mapping.selectsSourceTable(mapping.mapping().source().table())) {
                throw invalid("sourceTableScope");
            }
        }
        return new ValidationSelectedDeclarations(pipeline,original,artifacts,mappings,byMapping,operators);
    }
    static String syncTable(PipelineResource pipeline, ValidationDeclarations.Inspection output, String source, String physicalTable, String saved) {
        var step = singleOperator(output).orElse(null);
        String published = step != null && step.body() instanceof TransformBody.Aggregate ? step.id() : physicalTable;
        var rule = output.sync().rename();
        if (rule != null && rule.replace() != null && step != null && step.body() instanceof TransformBody.Join join
                && step.from() instanceof FromClause.Aliases aliases) {
            String alias = factAlias(join);
            if (alias != null && aliases.aliases().get(alias) instanceof FromRef.Literal fact) {
                boolean repeated = output.routes().stream().anyMatch(route ->
                        physicalTable.equals(route.table()) && !fact.equals(route.selector()));
                if (!repeated && pipeline.view() != null && fact.ref().endsWith("." + physicalTable))
                    repeated = pipeline.sourceBindings().stream().anyMatch(binding ->
                            !fact.ref().equals(binding + "." + physicalTable)
                                    && PipelineTableSelection.references(pipeline, binding, physicalTable));
                for (var route : output.routes())
                    if (fact.equals(route.selector())) return directTable(pipeline, route, physicalTable,
                            repeated ? fact.ref() : physicalTable, output.sync());
            }
        }
        if (output.steps().isEmpty() || rule != null && rule.replace() != null) {
            var destinations = new LinkedHashSet<String>();
            for (var route : output.routes())
                if (source.equals(route.source()) && (route.table() == null || route.table().equals(physicalTable)))
                    destinations.add(directTable(pipeline, route, physicalTable, published, output.sync()));
            if (saved != null && destinations.contains(saved)) return saved;
            if (destinations.size() > 1) throw invalid("targetTableScope");
            if (!destinations.isEmpty()) return destinations.getFirst();
        }
        return TableRename.apply(published, output.sync().rename());
    }

    String unionTarget(ValidationDeclarations.Route route, SyncElement sync) {
        return sync.rename() != null && sync.rename().replace() != null
                ? directTable(pipeline, route, route.table(), sync) : TableRename.apply(route.table(), sync.rename());
    }

    static String directTable(PipelineResource pipeline, ValidationDeclarations.Route route, String table, SyncElement sync) {
        return directTable(pipeline, route, table, table, sync);
    }

    private static String directTable(PipelineResource pipeline, ValidationDeclarations.Route route,
            String table, String published, SyncElement sync) {
        String binding = pipeline.sources().stream().filter(ref -> ref.id().equals(route.source()))
                .map(SourceRef::binding).findFirst().orElse(route.source());
        if (route.selector() instanceof FromRef.Literal literal) {
            String ref = literal.ref();
            if (route.table() == null) binding = ref;
            else if (ref.endsWith("." + table)) binding = ref.substring(0, ref.length() - table.length() - 1);
        }
        return TableRename.apply(TableRename.mappingKey(published, binding, sync.rename()), sync.rename());
    }

    private static String factAlias(TransformBody.Join join) {
        try {
            return io.tapstate.core.sql.SqlFrontEnd.factSource(join.sql()).declared();
        } catch (io.tapstate.core.sql.SqlFrontEndException unresolved) {
            return null;
        }
    }

    private static void requireOutputRoot(ValidationDeclarations.Inspection output, Choice choice, ArtifactStore artifacts) {
        var route = nestRoute(output);
        var step = route.isEmpty() ? singleOperator(output).orElse(null) : route.get(nestStart(route));
        if (step == null) return;
        String alias;
        if (step.body() instanceof TransformBody.Nest nest) {
            alias = nest.root().from();
        } else if (step.body() instanceof TransformBody.Join join) {
            alias = factAlias(join);
            if (alias == null) return;
        } else return;
        var inputs = route.isEmpty() ? physicalAliases(output, step, List.of(step), artifacts)
                : nestPhysicalAliases(output, step, route, artifacts);
        var root = inputs.map(tables -> tables.get(alias)).orElse(null);
        if (root != null && (!root.sourceId().equals(choice.sourceId()) || !root.table().equals(choice.table())))
            throw invalid("sourceTableScope");
    }

    static List<Step.Inline> nestRoute(ValidationDeclarations.Inspection output) {
        if (output.sync()!=null && output.view()!=null || !output.pending().isEmpty()) return List.of();
        var steps = output.routes().stream().map(ValidationDeclarations.Route::steps)
                .max(Comparator.comparingInt(List::size)).orElse(List.of());
        int start = nestStart(steps);
        if (start < 0 || steps.size() != output.steps().size()) return List.of();
        // A single tagged child can be the longest route. Its Map does not transform the parent.
        if (output.view() != null && start > 0 && steps.get(start).from() instanceof FromClause.Aliases aliases) {
            var root = ((TransformBody.Nest) steps.get(start).body()).root();
            if (!FromRef.literal(steps.get(start - 1).id()).equals(aliases.aliases().get(root.from()))) return List.of();
        }
        if (steps.subList(0, start).stream().anyMatch(step -> !staticMap(step) && !(step.body() instanceof TransformBody.Filter)))
            return List.of();
        if (output.sync() != null && ValidationNestExpansion.shape(steps)
                && output.routes().stream().allMatch(route -> steps.equals(route.steps()))) return steps;
        boolean chained = steps.size() > start + 1 && steps.get(start + 1).body() instanceof TransformBody.Nest;
        if (chained && start != 0) return List.of();
        int end = steps.getLast().body() instanceof TransformBody.MapProjection ? steps.size() - 1 : steps.size();
        if (end < steps.size() && !staticMap(steps.getLast())) return List.of();
        if (steps.subList(start + (chained ? 2 : 1), end).stream().anyMatch(step -> !(step.body() instanceof TransformBody.Filter)))
            return List.of();
        var childRoute = steps.subList(chained ? 1 : start, steps.size());
        if (output.routes().stream().anyMatch(route -> !steps.equals(route.steps()) && !childRoute.equals(route.steps())))
            return List.of();
        return steps;
    }

    static int nestStart(List<Step.Inline> steps) {
        for (int i = 0; i < steps.size(); i++) if (steps.get(i).body() instanceof TransformBody.Nest) return i;
        return -1;
    }

    static boolean staticMap(Step.Inline step) {
        return step.body() instanceof TransformBody.MapProjection map && map.softDelete() == null
                && map.fields().values().stream().noneMatch(FieldRule.Computed.class::isInstance);
    }

    static Optional<Map<String, ValidationTaskSpec.Table>> nestPhysicalAliases(ValidationDeclarations.Inspection output,
            Step.Inline nest, List<Step.Inline> route, ArtifactStore artifacts) {
        int start = nestStart(route);
        if (start == 0) return physicalAliases(output, nest, route, artifacts);
        if (!(nest.from() instanceof FromClause.Aliases aliases)) return Optional.empty();
        String root = ((TransformBody.Nest) nest.body()).root().from();
        if (!FromRef.literal(route.get(start - 1).id()).equals(aliases.aliases().get(root))) return Optional.empty();
        var physicalRoots = output.routes().stream().filter(candidate -> candidate.steps().equals(route)).distinct().toList();
        if (physicalRoots.size() != 1) return Optional.empty();
        var rootTable = physicalAliases(output, Map.of(root, physicalRoots.getFirst().selector()), route, artifacts);
        var childAliases = new LinkedHashMap<>(aliases.aliases());
        childAliases.remove(root);
        var related = physicalAliases(output, childAliases, route.subList(start, route.size()), artifacts);
        if (rootTable.isEmpty() || related.isEmpty()) return Optional.empty();
        var inputs = new LinkedHashMap<>(rootTable.orElseThrow());
        inputs.putAll(related.orElseThrow());
        return Optional.of(inputs);
    }

    static final int MAX_UNION_INPUTS = 4;

    /** Each physical branch has a unique route and can filter rows before the terminal Union. */
    static Optional<Step.Inline> terminalUnion(ValidationDeclarations.Inspection output) {
        return output.routes().size() > MAX_UNION_INPUTS ? Optional.empty() : terminalUnionShape(output);
    }

    /** Recognize the same routes for capacity diagnostics without admitting a wider merge. */
    static Optional<Step.Inline> terminalUnionShape(ValidationDeclarations.Inspection output) {
        if (output.sync() == null || !output.pending().isEmpty() || output.routes().size() < 2) return Optional.empty();
        var sources = new HashSet<List<String>>();
        Step.Inline union = null;
        for (var route : output.routes()) {
            var steps = route.steps();
            if (route.table() == null || !sources.add(List.of(route.source(), route.table())) || steps.isEmpty()
                    || !(steps.getLast().body() instanceof TransformBody.Union)
                    || union != null && !union.id().equals(steps.getLast().id())) return Optional.empty();
            for (var prefix : steps.subList(0, steps.size() - 1))
                if (!(prefix.body() instanceof TransformBody.Filter)) return Optional.empty();
            union = steps.getLast();
        }
        return Optional.ofNullable(union);
    }

    static Optional<Step.Inline> singleOperator(ValidationDeclarations.Inspection output) {
        if(output.view()!=null||!output.pending().isEmpty()||output.steps().size()!=1)return Optional.empty();
        return output.steps().values().stream().findFirst();
    }

    static Optional<Map<String,ValidationTaskSpec.Table>> physicalAliases(ValidationDeclarations.Inspection output,Step.Inline step,ArtifactStore artifacts) {
        return physicalAliases(output, step, List.of(step), artifacts);
    }

    static Optional<Map<String,ValidationTaskSpec.Table>> physicalAliases(ValidationDeclarations.Inspection output,
            Step.Inline step, List<Step.Inline> steps, ArtifactStore artifacts) {
        if (!(step.from() instanceof FromClause.Aliases aliases)) return Optional.empty();
        return physicalAliases(output, aliases.aliases(), steps, artifacts);
    }

    static Optional<Map<String, ValidationTaskSpec.Table>> physicalAliases(ValidationDeclarations.Inspection output,
            Map<String, FromRef> aliases, List<Step.Inline> steps, ArtifactStore artifacts) {
        if (aliases.size() > io.tapstate.core.validation.ValidationOperatorBinding.MAX_RELATIONS + 1) throw limit();
        var inputs=new LinkedHashMap<String,ValidationTaskSpec.Table>();
        for(var entry:aliases.entrySet()){
            var routes=output.routes().stream()
                    .filter(route->route.selector().equals(entry.getValue())&&route.steps().equals(steps)).distinct().toList();
            if(routes.size()!=1||routes.getFirst().table()==null)return Optional.empty();
            var route=routes.getFirst();
            var source=StoredArtifacts.requireSource(artifacts,route.source());
            if(!SourceTableSelection.selectsTableName(source,route.table()))return Optional.empty();
            inputs.put(entry.getKey(),table(entry.getKey(),source,route.table()));
        }
        return Optional.of(Collections.unmodifiableMap(inputs));
    }

    static ValidationTaskSpec.Table table(String node,SourceResource resource,String table){
        return new ValidationTaskSpec.Table(node,resource.id(),namespace(resource,"database"),namespace(resource,"schema"),table,null,null);
    }
    private static String namespace(SourceResource source,String field){
        var value=source.config().get(field);if(value==null)return null;
        if(!(value instanceof String text)||text.isBlank())throw invalid(field);ValidationError.fieldName(text,"selection."+field);return text;
    }
    ValidationTaskStore.DeclarationInputs original(){return original;}
    ArtifactStore artifacts(){return artifacts;}
    ValidationDeclarations.Inspection mapping(String id) {
        var value = inspections.get(id);
        if (value == null) throw invalid("mapping");
        return value;
    }
    List<ValidationDirectMappings.Declared> mappings(){return mappings;}
    List<ValidationTaskSpec.Mapping> operatorMappings(){return operatorMappings;}
    @Override public String toString(){return "ValidationSelectedDeclarations[mappings="+mappings.size()+"]";}
    private static void identifier(String value){if(value==null||value.isBlank())throw invalid("identity");ValidationError.fieldName(value,"selection.identity");}
    private static TapstateException invalid(String field){return new TapstateException(ValidationError.INVALID_CONTRACT,Map.of("field","selection."+field),null);}
    private static TapstateException limit(){return new TapstateException(ValidationError.VALUE_LIMIT_EXCEEDED,Map.of("limit","validation.declarations"),null);}
}
