package io.tapstate.app;

import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.TableRef;
import io.tapstate.core.model.WriteMode;
import io.tapstate.core.dsl.ValidationDeclarations;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.validation.*;
import io.tapstate.runtime.probe.ValidationEvaluation;
import java.util.*;

import static io.tapstate.core.validation.ValidationOperatorBinding.Strategy.*;

/** Resolve selected physical keys and actual read strategies without discovering or sampling business rows. */
final class ValidationOperatorCompiler {
    private ValidationOperatorCompiler() {}

    private enum TextKeys { NONE, AGGREGATE, ALL }

    static ValidationTaskCompiler.Compiled compile(NativeValidationMetadata.Scope scope,
            Map<String,ValidationTaskCompiler.Confirmation> confirmations, ValidationTaskSpec previous, List<String> order) {
        var selected = scope.declarations();
        var hashes = selected.original().dependencyHashes();
        var pipeline = selected.original().selection().pipelineId();
        if (previous != null && !previous.pipelineId().equals(pipeline)) return null;
        var count = scope.method() == ValidationMethod.COUNT;
        if (count ? !confirmations.isEmpty() : !confirmations.keySet().equals(Set.copyOf(order))) return null;
        var mappings = new HashMap<String,ValidationTaskSpec.Mapping>();
        if (!selected.mappings().isEmpty()) {
            var direct = ValidationTaskCompiler.compileDeclaration(scope,confirmations,previous,null);
            for (var item : direct.comparison().mappings()) {
                var inputs=scope.inputs(item.mappingId());
                if (!count || inputs.isEmpty()) { mappings.put(item.mappingId(),item);continue; }
                var source=rawCount(scope,item.source(),inputs.getFirst(),TextKeys.NONE);
                var target=rawCount(scope,item.target(),inputs.getLast(),TextKeys.NONE);
                if(source==null || target==null)return null;
                if(source.binding.strategy()==NATIVE_COUNT && target.binding.strategy()==NATIVE_COUNT)return null;
                mappings.put(item.mappingId(),new ValidationTaskSpec.Mapping(item.mappingId(),item.outputKind(),item.outputId(),
                        source.table,target.table,null,new ValidationOperatorBinding(source.binding,target.binding,List.of(),List.of(),List.of())));
            }
        }
        var savedScans = new HashSet<String>();
        if (previous != null) for (var old : previous.mappings()) {
            if (old.operator() != null && old.operator().source().strategy() == ORDERED_SCAN
                    && old.operator().comparisonKey().isEmpty()) savedScans.add(old.mappingId());
        }
        for (var draft : selected.operatorMappings()) {
            scope.require();
            var output = selected.mapping(draft.mappingId());
            var inputs = scope.inputs(draft.mappingId());
            if(count && ValidationOperatorProgram.countViewParents(output,draft)){
                if(inputs.size()!=2)return null;
                var key=List.of(output.view().primaryKey());
                var model=scope.operatorModel(draft.source());
                if(model==null || !(model.model().model().primaryKey().equals(key) || model.model().model().requiredUniqueKeys().contains(key))
                        || inputs.getFirst().declaredKeys().stream().noneMatch(index->index.fields().equals(key)))return null;
                var source=side(scope,draft.source(),inputs.getFirst(),true,null);
                var target=side(scope,draft.target(),inputs.getLast(),true,null);
                if(source==null || target==null || source.binding.strategy()!=NATIVE_COUNT || target.binding.strategy()!=NATIVE_COUNT)return null;
                var binding=new ValidationOperatorBinding(source.binding,target.binding,List.of(),List.of(),
                        ValidationOperatorProgram.parentCountRules(output,hashes.get(pipeline)));
                mappings.put(draft.mappingId(),new ValidationTaskSpec.Mapping(draft.mappingId(),draft.outputKind(),
                        draft.outputId(),source.table,target.table,null,binding));
                continue;
            }
            var nest=ValidationNestPreflight.declare(output,draft,selected.artifacts()).orElse(null);
            boolean expandedNest = nest != null && ValidationNestExpansion.shape(output.routes().getFirst().steps());
            if (expandedNest && !ValidationNestExpansion.eligible(scope, output, draft, inputs)) return null;
            var join=scope.join(draft.mappingId());
            var aliases=join==null?null:ValidationSelectedDeclarations.physicalAliases(output,
                    ValidationSelectedDeclarations.singleOperator(output).orElseThrow(),selected.artifacts()).orElseThrow();
            boolean union=ValidationSelectedDeclarations.terminalUnion(output).isPresent();
            if (union) ValidationOperatorProgram.unionFilters(output);
            boolean linear=nest==null && join==null && !union;
            if (union && (output.routes().size()<2
                    || output.routes().size()>4 || inputs.size()!=output.routes().size()+1))return null;
            if (inputs.size()<2 || !output.pending().isEmpty()) return null;
            if (linear && (inputs.size()!=2 || output.routes().size()!=1)) return null;
            var stepNode=ValidationSelectedDeclarations.singleOperator(output).orElse(null);
            var aggregate=stepNode!=null && stepNode.body() instanceof TransformBody.Aggregate group?group:null;
            var history = ValidationHistoryInput.inspect(output);
            if (history != null && history.required(scope, draft, confirmations.get(draft.mappingId()))) return null;
            boolean replay=linear && history == null && ValidationReplay.needed(output);
            if(output.sync()==null && replay)return null;
            if (linear && aggregate==null && !replay && history==null && output.steps().values().stream().anyMatch(step -> !(step.body() instanceof TransformBody.MapProjection
                    || step.body() instanceof TransformBody.Filter))) return null;
            String indexedArray = linear && aggregate == null && !replay && history == null
                    ? ValidationLinearRules.compile(output, ValidationOperatorProgram.LIMITS).indexedArray() : null;
            if (indexedArray != null) {
                var observed = scope.operatorModel(draft.source());
                if (observed == null || !observed.artifactHash().equals(inputs.getFirst().artifactHash())
                        || observed.model().model().fields().stream().noneMatch(field -> field.name().equals(indexedArray)
                        && field.type() == io.tapstate.core.common.TapstateType.ARRAY)) return null;
            }
            var confirmed = confirmations.get(draft.mappingId());
            if (aggregate==null && !replay && !expandedNest && !preservesIdentity(scope,output,draft,inputs.getFirst(),confirmed)) return null;
            List<String> physicalFields=null;
            var derived=new HashMap<String,String>();
            if(aggregate!=null){
                var model=scope.operatorModel(draft.source());
                if(model==null)return null;
                var types=new LinkedHashMap<String,io.tapstate.core.dsl.aggregate.ValueType>();
                var original=model.model().model();
                original.fields().forEach(field->types.put(field.name(),io.tapstate.core.dsl.aggregate.ValueType.of(field.type())));
                var spec=io.tapstate.core.dsl.AggregateStepRules.compile(stepNode.id(),aggregate,types,true,original.primaryKey(),draft.source().table());
                physicalFields=spec.key();
                if(physicalFields.size()<spec.groupBy().size())return null;
                int part=0;
                for(var expression:aggregate.groupBy().values())if(!expression.equals("$"+physicalFields.get(part++)))return null;
                if (confirmed!=null && (!confirmed.fields().stream().map(ValidationTaskCompiler.Pair::source).toList().equals(spec.outputKey())
                        || !confirmed.fields().stream().map(ValidationTaskCompiler.Pair::target).toList().equals(spec.outputKey())))return null;
                scope.aggregates.put(draft.mappingId(),spec);
            }
            Set<String> jsonExpansions = Set.of();
            if(replay){
                var model=scope.operatorModel(draft.source());
                if(model==null || model.model().model().primaryKey().isEmpty())return null;
                physicalFields=model.model().model().primaryKey();
                jsonExpansions = DeclaredJsonUnwind.steps(model.model().model(), output.routes().getFirst().steps());
                for(var step:output.routes().getFirst().steps()){
                    if(step.body() instanceof TransformBody.Unwind unwind){
                        var locator=io.tapstate.core.dsl.UnwindWriteKeys.elementLocator(unwind);
                        if(locator==null)return null;
                        if(unwind.elementKey()==null)derived.put(locator,step.id());
                    }
                    if(step.body() instanceof TransformBody.MapProjection map && map.fields().values().stream()
                            .anyMatch(rule->rule instanceof FieldRule.Computed computed && !computed.celExpr().matches(
                                    "after[.][a-zA-Z_][a-zA-Z_0-9]*( *([-+*/] *[0-9]+|[-*/] *after[.][a-zA-Z_][a-zA-Z_0-9]*))?")))return null;
                }
                try (var replayProgram = new ValidationReplay(output, physicalFields, draft.source().table(), scope::require)) {
                    var writeKey = replayProgram.outputFields();
                    if (confirmed != null && (!confirmed.fields().stream().map(ValidationTaskCompiler.Pair::target).toList().equals(writeKey)
                            || !confirmed.fields().stream().map(ValidationTaskCompiler.Pair::source).toList().equals(writeKey))) return null;
                    scope.require();
                }
            }
            boolean preservesRoots = aggregate==null && !replay && !expandedNest && output.steps().values().stream().noneMatch(step -> step.body() instanceof TransformBody.Filter);
            if(union)preservesRoots=preservesRoots && output.sync().writeMode()==WriteMode.APPEND;
            if (join!=null) {
                var fact=join.factSource();
                if (scope.relations(draft.mappingId()).relations().stream().anyMatch(rel->!fact.declared().equals(rel.parentAlias()))) return null;
                if (confirmed!=null && confirmed.fields().stream().anyMatch(pair->!pair.target().equals(join.publishedAs(fact.name(),pair.source()))))return null;
                preservesRoots=scope.relations(draft.mappingId()).relations().stream().allMatch(rel->"LEFT".equals(rel.direction()));
            }
            var range = count && indexedArray == null && !preservesRoots && !savedScans.contains(draft.mappingId())
                    && inputs.getFirst().partitionCount() && (linear && !replay || nest != null)
                    ? ValidationOperatorProgram.range(output) : null;
            var rangeSide = range == null ? null : nativeRange(scope, draft.source(), inputs.getFirst(), range.field(),
                    nest == null ? null : nest.root().key());
            boolean staticMapKeys = !count && linear && output.sync()!=null && !output.steps().isEmpty()
                    && output.steps().values().stream().allMatch(ValidationSelectedDeclarations::staticMap);
            var sourceText = staticMapKeys ? TextKeys.ALL : TextKeys.NONE;
            var source = rangeSide;
            if (source == null) {
                if (count && preservesRoots && linear) {
                    source = rawCount(scope, draft.source(), inputs.getFirst(), TextKeys.NONE);
                } else {
                    var sourceFields = physicalFields;
                    if (!count && !replay && aggregate == null)
                        sourceFields = confirmed.fields().stream().map(ValidationTaskCompiler.Pair::source).toList();
                    source = side(scope, draft.source(), inputs.getFirst(), count && preservesRoots, sourceFields, false, sourceText);
                }
            }
            var lastWriter = replay ? output.routes().getFirst().steps().reversed().stream()
                    .map(step -> step.body()).filter(body -> !(body instanceof TransformBody.Filter)).findFirst().orElse(null) : null;
            boolean ordinalWrite = !count && replay && output.sync().writeMode()!=WriteMode.APPEND
                    && lastWriter instanceof TransformBody.Unwind unwind
                    && unwind.elementKey()==null && !Boolean.TRUE.equals(unwind.preserveNullAndEmptyArrays())
                    && derived.size()==1 && confirmed.fields().size()==physicalFields.size()+1
                    && confirmed.fields().getLast().target().equals(unwind.includeArrayIndex())
                    && output.steps().values().stream().allMatch(step -> step.body()==unwind
                            || step.body() instanceof TransformBody.Filter
                            || step.body() instanceof TransformBody.MapProjection map && map.softDelete()==null
                            && map.fields().values().stream().noneMatch(FieldRule.Computed.class::isInstance));
            var targetText = aggregate != null ? TextKeys.AGGREGATE : sourceText;
            var target = count ? rawCount(scope, draft.target(), inputs.getLast(), targetText)
                    : side(scope, draft.target(), inputs.getLast(), false,
                            confirmed.fields().stream().map(ValidationTaskCompiler.Pair::target).toList(), ordinalWrite, targetText);
            if (source == null || target == null) return null;
            if (staticMapKeys) {
                var left = source.binding.physicalKey();
                var right = target.binding.physicalKey();
                for (int i = 0; i < left.size(); i++)
                    if (left.get(i).domain() != right.get(i).domain()) return null;
            }
            if(replay && source.binding.strategy()!=ORDERED_SCAN)return null;
            var rules = ValidationOperatorProgram.confirmed(ValidationOperatorProgram.rules(output,hashes.get(pipeline),jsonExpansions),
                    confirmed==null?null:confirmed.id());
            if (rangeSide != null) rules = ValidationOperatorProgram.rangeRules(rules);
            var keys = count ? List.<ValidationOperatorBinding.Component>of() : (replay||aggregate!=null?target:source).binding.physicalKey().stream()
                    .map(field -> aggregate!=null?new ValidationOperatorBinding.Component(ValidationOperatorBinding.Origin.DECLARATION,stepNode.id(),field):derived.containsKey(field.path().getFirst())
                            ? new ValidationOperatorBinding.Component(ValidationOperatorBinding.Origin.ORDINAL,derived.get(field.path().getFirst()),field)
                            : new ValidationOperatorBinding.Component(ValidationOperatorBinding.Origin.FIELD,null,field)).toList();
            var relations = new ArrayList<ValidationOperatorBinding.Relation>();
            var branches=new ArrayList<ValidationOperatorBinding.Branch>();
            if (union) {
                for(var route:output.routes()) {
                    if(route.table()==null || !io.tapstate.core.model.TableRename.apply(route.table(),output.sync().rename())
                            .equals(draft.target().table()))return null;
                    if(route.source().equals(draft.source().sourceId()) && route.table().equals(draft.source().table()))continue;
                    var resource=StoredArtifacts.requireSource(selected.artifacts(),route.source());
                    if(!SourceTableSelection.selectsTableName(resource,route.table()))return null;
                    var table=ValidationSelectedDeclarations.table(route.source(),resource,route.table());
                    var facts=inputs.stream().filter(input->input.sourceId().equals(route.source()) && input.table().equals(route.table())
                            && !input.role().equals("TARGET")).findFirst().orElse(null);
                    if (facts==null)return null;
                    var part=side(scope,table,facts,count && preservesRoots,count && preservesRoots?null:
                            source.binding.physicalKey().stream().map(field->field.path().getFirst()).toList());
                    if (part==null || part.binding.strategy()!=source.binding.strategy()
                            || !part.binding.physicalKey().equals(source.binding.physicalKey()))return null;
                    branches.add(new ValidationOperatorBinding.Branch(part.table,part.binding));
                }
                if(branches.isEmpty())return null;
            }
            if (!union && !linear && rangeSide == null && (!count || !preservesRoots)) {
                var tables = nest!=null?nest.inputs():aliases;
                var evidence=scope.relations(draft.mappingId());
                if (evidence==null || !evidence.findings().isEmpty()) return null;
                var paths=new HashMap<List<String>,String>();
                for (var relation : evidence.relations()) {
                    var shape = ValidationOperatorBinding.Shape.valueOf(relation.shape());
                    var table=tables.get(relation.alias());
                    var facts=inputs.stream().filter(item->item.sourceId().equals(table.sourceId()) && item.table().equals(table.table())
                            && !item.role().equals("TARGET")).findFirst().orElse(null);
                    if (facts==null || relation.physicalIdentity().isEmpty()) return null;
                    boolean tagged = nest != null && !nest.branches().parts().isEmpty() && facts.role().equals("DEPENDENCY");
                    var child=side(scope,table,facts,false,relation.physicalIdentity(),false,tagged ? TextKeys.ALL : TextKeys.NONE);
                    if (child==null) return null;
                    var parent=scope.operatorModel(tables.get(relation.parentAlias()));
                    var parentFields=ValidationKeyMetadata.describe(parent.model().model()).fields();
                    var childFields=ValidationKeyMetadata.describe(scope.operatorModel(table).model().model()).fields();
                    var member = relation.memberIdentity().stream().map(field ->
                            nest!=null && nest.branches().parts().containsKey(relation.alias())
                            && nest.branches().parts().get(relation.alias()).field().equals(field)
                            ? nest.branches().tagKey(relation.alias()) : childFields.get(field)).toList();
                    var targetMember = member;
                    if (shape == ValidationOperatorBinding.Shape.FLAT) {
                        var observed = scope.operatorModel(draft.target());
                        var targetFields = ValidationKeyMetadata.describe(observed.model().model()).fields();
                        var flatKey = relation.physicalIdentity().stream().map(targetFields::get).toList();
                        var sourceKey = relation.physicalIdentity().stream().map(childFields::get).toList();
                        if (flatKey.stream().noneMatch(Objects::isNull) &&
                                java.util.stream.IntStream.range(0, flatKey.size()).allMatch(part ->
                                        flatKey.get(part).domain() == sourceKey.get(part).domain()
                                        && flatKey.get(part).numericPolicy() == sourceKey.get(part).numericPolicy())) {
                            member = sourceKey;
                            targetMember = flatKey;
                        }
                    }
                    var path=relation.path();
                    var part = nest==null ? null : nest.branches().parts().get(relation.alias());
                    String id=part==null ? "relation-"+relations.size() : "tag-"+CanonicalHash.ofText(path.getLast()+"/"+part.tag());
                    String parentId=path.size()==1?null:paths.get(path.subList(0,path.size()-1));
                    if (path.size()>1 && parentId==null) return null;
                    paths.put(path,id);
                    var sourceKey=relation.lookup().stream().map(pair->childFields.get(pair.sourceField())).toList();
                    if (sourceKey.stream().anyMatch(field->field.domain()!=ValidationKey.Kind.EXACT_NUMBER)) return null;
                    relations.add(new ValidationOperatorBinding.Relation(id,parentId,List.of(path.getLast()),
                            shape,child.table,
                            relation.lookup().stream().map(pair->parentFields.get(pair.parentField())).toList(),
                            sourceKey,member,targetMember,child.binding.artifactHash(),child.binding.capabilityHash(),child.binding.physicalKey()));
                }
            }
            var binding = new ValidationOperatorBinding(source.binding,target.binding,keys,relations,rules,branches);
            mappings.put(draft.mappingId(),new ValidationTaskSpec.Mapping(draft.mappingId(),draft.outputKind(),
                    draft.outputId(),source.table,target.table,null,binding));
        }
        var ordered = order.stream().map(mappings::get).toList();
        long revision = previous == null ? 1 : previous.mappingRevision();
        if (previous != null && !ordered.equals(previous.mappings())) revision++;
        var spec = new ValidationTaskSpec(pipeline,hashes,revision,"operator-full-v1",ordered);
        spec.requireFor(scope.method(),ValidationMode.FULL);
        scope.require();
        return new ValidationTaskCompiler.Compiled(spec,ValidationTaskCompiler.fingerprint(spec,scope.method(),
                List.of(), selected.original().parentGeneration()),scope.method());
    }

    private static boolean preservesIdentity(NativeValidationMetadata.Scope scope,ValidationDeclarations.Inspection output,
            ValidationTaskSpec.Mapping draft, ValidationEvaluation.Input input, ValidationTaskCompiler.Confirmation confirmed) {
        if (output.sync()!=null && output.sync().writeMode()==WriteMode.APPEND && confirmed==null) return true;
        if (output.sync()==null && output.view().writeMode()==WriteMode.APPEND)return false;
        var source=scope.operatorModel(draft.source());
        if (source==null) return false;
        var primary=source.model().model().primaryKey();
        if (primary.isEmpty() || input.declaredKeys().stream().noneMatch(index->index.fields().equals(primary))) return false;
        var projected=new ArrayList<>(primary);
        var route = output.view()==null ? output.routes().getFirst() : output.routes().stream()
                .filter(r -> r.source().equals(draft.source().sourceId()) && draft.source().table().equals(r.table()))
                .findFirst().orElse(null);
        if (route == null) {
            // A whole-source route feeds one view collection. A selected table alone cannot exclude fan-in.
            if (output.routes().size() != 1) return false;
            route = output.routes().getFirst();
            if (route.table() != null || !route.source().equals(draft.source().sourceId())) return false;
            var tables = StoredArtifacts.requireSource(scope.declarations().artifacts(), route.source()).tables();
            if (tables == null || tables.size() != 1 || tables.getFirst() instanceof TableRef.Regex) return false;
        }
        for (var step:route.steps()) {
            if (!(step.body() instanceof TransformBody.MapProjection projection)) continue;
            if (projection.softDelete()!=null) return false;
            var fields=projection.outputFields();
            for(int i=0;i<projected.size();i++) {
                String key=projected.get(i);
                var renames=fields.entrySet().stream()
                        .filter(entry->entry.getValue() instanceof FieldRule.Rename rename && rename.sourceField().equals(key))
                        .map(Map.Entry::getKey).toList();
                if(renames.size()==1)projected.set(i,renames.getFirst());
                else if(!renames.isEmpty() || fields.containsKey(key))return false;
            }
        }
        var explicit=output.sync()==null ? Optional.of(List.of(output.view().primaryKey()))
                :output.sync().matchFieldsForTable(draft.target().table());
        if (explicit.isPresent() && !projected.equals(explicit.get()))return false;
        return confirmed==null || primary.equals(confirmed.fields().stream().map(ValidationTaskCompiler.Pair::source).toList())
                && (scope.join(draft.mappingId())!=null || projected.equals(confirmed.fields().stream().map(ValidationTaskCompiler.Pair::target).toList()));
    }

    private record Side(ValidationTaskSpec.Table table,ValidationOperatorBinding.Side binding) {}

    /** Only for a complete table whose rows each contribute one count. Keep established paths first. */
    private static Side rawCount(NativeValidationMetadata.Scope scope, ValidationTaskSpec.Table table,
                                 ValidationEvaluation.Input input, TextKeys textKeys) {
        var current = side(scope, table, input, true, null, false, textKeys);
        if (current != null || !input.batchRead() || !Boolean.TRUE.equals(input.present())
                || !input.table().equals(table.table()) || !input.sourceId().equals(table.sourceId())) return current;
        return new Side(table, new ValidationOperatorBinding.Side(BATCH_SCAN, List.of(), input.artifactHash(),
                CanonicalHash.ofText("batch-count-v1")));
    }

    private static Side nativeRange(NativeValidationMetadata.Scope scope, ValidationTaskSpec.Table table,
                                    ValidationEvaluation.Input input, String field, List<String> rootKey) {
        if (!Boolean.TRUE.equals(input.present()) || !input.table().equals(table.table())
                || !input.sourceId().equals(table.sourceId())) return null;
        var observed = scope.operatorModel(table);
        if (observed == null) return null;
        var model = observed.model().model();
        if (rootKey != null && !rootKey.equals(model.primaryKey())) return null;
        // A range on a nullable or absent value can fail evaluation instead of excluding the row.
        boolean required = input.declaredKeys().stream().anyMatch(key -> key.fields().contains(field)
                && (key.primary() && key.fields().equals(model.primaryKey()) || model.requiredUniqueKeys().contains(key.fields())));
        if (!required || model.fields().stream().noneMatch(value -> value.name().equals(field)
                && value.type() == io.tapstate.core.common.TapstateType.INT64)) return null;
        var bound = observed.model().binding();
        var actual = new ValidationTaskSpec.Table(table.nodeId(), table.sourceId(), table.database(), table.schema(),
                table.table(), bound.modelVersion(), bound.codecBinding());
        return new Side(actual, new ValidationOperatorBinding.Side(NATIVE_COUNT, List.of(), input.artifactHash(),
                CanonicalHash.ofText(ValidationOperatorProgram.RANGE_VERSION + "/" + field)));
    }

    /** Check only the metadata for a necessary merge. Never construct or authorize a wider executable Union. */
    static boolean hasOrderedUnionInputs(NativeValidationMetadata.Scope scope, List<ValidationEvaluation.Input> inputs,
            ValidationDeclarations.Inspection output, ValidationTaskCompiler.Confirmation confirmed, boolean allowText) {
        List<ValidationKeyBinding.Component> expected = null;
        for (var input : inputs) {
            if (!Boolean.TRUE.equals(input.present()) || !input.advancedQuery() || !input.indexQuery()
                    || input.declaredKeys().isEmpty()) return false;
            scope.require();
            var table = new ValidationTaskSpec.Table(input.sourceId(), input.sourceId(), input.database(), input.schema(),
                    input.table(), null, null);
            var model = scope.operatorModel(table);
            if (model == null || !model.artifactHash().equals(input.artifactHash())) return false;
            var keys = model.model().model().primaryKey();
            if (keys.isEmpty()) return false;
            if (expected == null) {
                var target = io.tapstate.core.model.TableRename.apply(input.table(), output.sync().rename());
                if (!keys.equals(output.sync().matchFieldsForTable(target).orElse(keys))) return false;
                if (confirmed != null && (!keys.equals(confirmed.fields().stream().map(ValidationTaskCompiler.Pair::source).toList())
                        || !keys.equals(confirmed.fields().stream().map(ValidationTaskCompiler.Pair::target).toList()))) return false;
            }
            var selected = orderedSide(table, input, keys, false, allowText ? TextKeys.ALL : TextKeys.NONE, model);
            if (selected == null || expected != null && !expected.equals(selected.binding.physicalKey())) return false;
            expected = selected.binding.physicalKey();
        }
        return true;
    }

    private static Side side(NativeValidationMetadata.Scope scope, ValidationTaskSpec.Table table,
                             ValidationEvaluation.Input input, boolean nativeAllowed, List<String> confirmed) {
        return side(scope,table,input,nativeAllowed,confirmed,false,TextKeys.NONE);
    }

    private static Side side(NativeValidationMetadata.Scope scope, ValidationTaskSpec.Table table,
                             ValidationEvaluation.Input input, boolean nativeAllowed, List<String> confirmed,
                             boolean ordinalWrite, TextKeys textKeys) {
        if (!Boolean.TRUE.equals(input.present()) || !input.table().equals(table.table())
                || !input.sourceId().equals(table.sourceId())) return null;
        if (nativeAllowed && input.partitionCount())
            return new Side(table,new ValidationOperatorBinding.Side(NATIVE_COUNT,List.of(),input.artifactHash(),
                    CanonicalHash.ofText("partition-count-v1")));
        if (!input.advancedQuery() || !input.indexQuery()) return null;
        return orderedSide(table, input, confirmed, ordinalWrite, textKeys, scope.operatorModel(table));
    }

    private static Side orderedSide(ValidationTaskSpec.Table table,
            ValidationEvaluation.Input input, List<String> confirmed, boolean ordinalWrite, TextKeys textKeys,
            NativeValidationMetadata.Side observed) {
        if (observed == null) return null;
        var model = observed.model().model();
        var index = input.declaredKeys().stream().filter(key -> confirmed == null || confirmed.equals(key.fields()))
                // An ordinal write already derives its non-null identity from a parent PK and an array index.
                // Still require a current, complete unique index in write order and verify every read key.
                .filter(key -> ordinalWrite || key.primary() || model.primaryKey().equals(key.fields()) || model.requiredUniqueKeys().contains(key.fields()))
                .sorted(Comparator.comparing(ValidationEvaluation.Index::primary).reversed()
                        .thenComparing(key -> String.join("\\n",key.fields()))).findFirst().orElse(null);
        if (index == null) return null;
        var fields = ValidationKeyMetadata.describe(model).fields();
        var keys = new ArrayList<ValidationKeyBinding.Component>();
        for (var name : index.fields()) {
            var field = fields.get(name);
            if (field == null || field.domain() != ValidationKey.Kind.EXACT_NUMBER && !(field.domain()==ValidationKey.Kind.TEXT &&
                    (textKeys == TextKeys.ALL || textKeys == TextKeys.AGGREGATE && name.equals("aggregate")))
                    || field.numericPolicy() != ValidationKeyBinding.NumericPolicy.EXACT_ONLY) return null;
            keys.add(field);
        }
        var bound = observed.model().binding();
        var actual = new ValidationTaskSpec.Table(table.nodeId(),table.sourceId(),table.database(),table.schema(),
                table.table(),bound.modelVersion(),bound.codecBinding());
        return new Side(actual,new ValidationOperatorBinding.Side(ORDERED_SCAN,keys,input.artifactHash(),
                CanonicalHash.ofText("ordered-v1/" + index.primary() + "/" + String.join("/",index.fields()))));
    }
}
