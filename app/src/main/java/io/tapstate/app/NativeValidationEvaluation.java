package io.tapstate.app;

import io.tapstate.adapters.transform.ValidationScript;
import io.tapstate.core.dsl.ValidationDeclarations;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.WriteMode;
import io.tapstate.core.validation.*;
import io.tapstate.runtime.probe.*;
import java.util.*;

/** Independent server-derived evaluation. The outer metadata frame also owns its response projection. */
final class NativeValidationEvaluation implements ValidationEvaluationProbe {
    private final NativeValidationMetadata metadata;private final java.util.function.Supplier<ValidationOperation.Context> context;
    NativeValidationEvaluation(NativeValidationMetadata metadata){this(metadata,()->null);}
    NativeValidationEvaluation(NativeValidationMetadata metadata,java.util.function.Supplier<ValidationOperation.Context> context){this.metadata=Objects.requireNonNull(metadata);this.context=Objects.requireNonNull(context); }
    @Override public ValidationEvaluation evaluate(ValidationEvaluation.Request request){
        var confirmations=new LinkedHashMap<String,ValidationTaskCompiler.Confirmation>();
        request.confirmations().forEach((id,value)->confirmations.put(id,new ValidationTaskCompiler.Confirmation(value.id(),
                value.fields().stream().map(pair->new ValidationTaskCompiler.Pair(pair.source(),pair.target())).toList())));
        var projections=new LinkedHashMap<String,NativeValidationMetadata.Projection>();
        if(request.method()==ValidationMethod.UNIQUE_KEY)confirmations.forEach((id,value)->projections.put(id,new NativeValidationMetadata.Projection(
                value.fields().stream().map(ValidationTaskCompiler.Pair::source).toList(),value.fields().stream().map(ValidationTaskCompiler.Pair::target).toList())));
        boolean saved = request.savedRead() && request.previous() != null && !request.inspectMetadata()
                && request.previousMethod() == request.method() && sameSelection(request);
        var prior = new HashMap<String, ValidationSelectedDeclarations.Choice>();
        if (request.previous() != null) for (var mapping : request.previous().mappings())
            prior.put(mapping.mappingId(), ValidationSelectedDeclarations.Choice.saved(mapping));
        var choices = request.choices().stream().map(choice -> {
            var old = prior.get(choice.mappingId());
            if (old != null && old.outputId().equals(choice.outputId()) && old.sourceId().equals(choice.sourceId())
                    && old.table().equals(choice.table())) return old;
            return new ValidationSelectedDeclarations.Choice(choice.mappingId(), choice.outputId(), choice.sourceId(), choice.table());
        }).toList();
        var scope = saved
                ? metadata.inspectSaved(request.selection(), choices, request.method(), projections, request.deadline())
                : metadata.inspect(request.selection(), choices, request.method(), projections, request.deadline(), request.inspectMetadata());
        try{
            boolean hasOperators=!scope.declarations().operatorMappings().isEmpty();
            boolean countUnavailable=request.method()==ValidationMethod.COUNT&&scope.mappings().stream()
                    .anyMatch(value->missingNativeCount(value.source())||missingNativeCount(value.target()));
            boolean needsConfirmation = request.method() != ValidationMethod.COUNT && confirmations.isEmpty();
            boolean canCompile = !countUnavailable && !needsConfirmation;
            if(request.inspectMetadata()&&!confirmations.isEmpty()){
                if(hasOperators)ValidationTaskCompiler.verifyConfirmedMappings(scope,confirmations);
                else ValidationTaskCompiler.compile(scope,confirmations,request.previous());
            }
            ValidationTaskCompiler.Compiled compiled=!hasOperators&&canCompile
                    ?ValidationTaskCompiler.compileDeclaration(scope,confirmations,request.previous(),request.previousMethod()):null;
            boolean enabled=(hasOperators || countUnavailable || request.previous()!=null && request.previous().hasOperatorBindings())
                    && scope.writesEnabled();
            var rejectedScripts = request.inspectMetadata() ? rejectedScripts(scope) : Set.<String>of();
            if(rejectedScripts.isEmpty() && enabled && request.inspectMetadata() && (canCompile || countUnavailable) && (hasOperators || countUnavailable))
                compiled=ValidationOperatorCompiler.compile(scope,confirmations,request.previous(),
                        request.choices().stream().map(ValidationEvaluation.Choice::mappingId).toList());
            if(enabled && !request.inspectMetadata() && request.previous()!=null && request.previous().hasOperatorBindings()
                    && request.previousMethod()==request.method() && sameSelection(request)) {
                var previous=request.previous();
                compiled=new ValidationTaskCompiler.Compiled(previous,ValidationTaskCompiler.fingerprint(previous,request.method(),List.of(),
                        scope.declarations().original().parentGeneration()),request.method());
            }
            var lostArrays = new HashMap<String, ValidationEvaluation.Finding>();
            if (enabled && request.inspectMetadata() && hasOperators
                    && !(compiled != null && request.previousMethod() == request.method()
                    && compiled.comparison().equals(request.previous()))) {
                for (var mapping : scope.declarations().operatorMappings()) {
                    var missing = lostArray(scope, mapping);
                    if (missing != null) lostArrays.put(mapping.mappingId(), missing);
                }
                if (!lostArrays.isEmpty()) compiled = null;
            }
            var pinned=new HashMap<String,ValidationTaskSpec.Mapping>();
            if(compiled!=null)for(var item:compiled.comparison().mappings())pinned.put(item.mappingId(),item);
            var mappings=new ArrayList<ValidationEvaluation.Mapping>();long projected=0;
            var actual=new HashMap<String,NativeValidationMetadata.Mapping>();scope.mappings().forEach(value->actual.put(value.id(),value));
            for(var declared:scope.declarations().mappings()){
                var observed=actual.get(declared.mapping().mappingId());
                var source=side(declared.mapping().source(),observed == null ? null : observed.source(),true);
                var target=side(declared.mapping().target(),observed == null ? null : observed.target(),false);
                projected+=projectionBytes(source)+projectionBytes(target);
                if(projected>8L*1024*1024)throw new io.tapstate.core.common.TapstateException(ValidationError.VALUE_LIMIT_EXCEEDED,Map.of("limit","validation.evaluationProjection"),null);
                var findings=new ArrayList<ValidationEvaluation.Finding>();
                var readiness=observed==null?ValidationEvaluation.Readiness.NOT_CHECKED
                        :request.method()==ValidationMethod.COUNT||!confirmations.isEmpty()?ValidationEvaluation.Readiness.AVAILABLE
                        :ValidationEvaluation.Readiness.KEY_CONFIRMATION_REQUIRED;
                var actualPlan=pinned.get(declared.mapping().mappingId());
                if(actualPlan!=null && actualPlan.operator()!=null) {
                    var facts=scope.inputs(actualPlan.mappingId());
                    var plans=facts.stream().map(input->strategy(input,(input.role().equals("SOURCE")?
                            actualPlan.operator().source():actualPlan.operator().target()).strategy().name())).toList();
                    mappings.add(new ValidationEvaluation.Mapping(actualPlan.mappingId(),source,target,readiness,List.of(),List.of(),List.of(),plans));
                    continue;
                }
                if(observed!=null&&(missingNativeCount(observed.source())||missingNativeCount(observed.target()))){
                    addCountFinding(findings,declared.mapping().source(),observed.source());
                    addCountFinding(findings,declared.mapping().target(),observed.target());
                    if (findings.stream().anyMatch(item -> ValidationError.FULL_EXACT_COUNT_UNAVAILABLE.code().equals(item.code()))) {
                        readiness = ValidationEvaluation.Readiness.UNAVAILABLE;
                    } else if (!scope.writesEnabled()) {
                        readiness = ValidationEvaluation.Readiness.WRITE_DISABLED;
                        findings.add(writesDisabled(request.selection().pipelineId()));
                    } else {
                        readiness = ValidationEvaluation.Readiness.NOT_CHECKED;
                    }
                }
                mappings.add(new ValidationEvaluation.Mapping(declared.mapping().mappingId(),source,target,readiness,findings));
            }
            for(var mapping:scope.declarations().operatorMappings()){
                var output=scope.declarations().mapping(mapping.mappingId());
                var findings=new ArrayList<ValidationEvaluation.Finding>();
                if(!enabled)findings.add(writesDisabled(request.selection().pipelineId()));
                var replayRules = request.inspectMetadata() ? replayRules(output, findings, rejectedScripts, enabled)
                        : List.<ValidationEvaluation.ReplayRule>of();
                boolean unavailable = replayRules.stream().anyMatch(rule -> rejectedScripts.contains(rule.node()));
                var inputs=scope.inputs(mapping.mappingId());
                var evidence=scope.relations(mapping.mappingId());
                boolean hasRelationFindings = evidence != null && !evidence.findings().isEmpty();
                var confirmed = confirmations.get(mapping.mappingId());
                var ordinal = enabled && request.inspectMetadata() && compiled == null
                        && (request.previous() == null || !request.previous().hasOperatorBindings()
                        || request.previousMethod() == ValidationMethod.COUNT)
                        ? ValidationNestExpansion.ordinalFinding(scope, output, mapping, inputs, confirmed) : null;
                if (request.inspectMetadata() && compiled == null) {
                    if (ordinal != null) {
                        findings.add(ordinal);
                        unavailable = true;
                    }
                    if (evidence != null && (evidence.incompatibleCondition() || evidence.findings().stream().anyMatch(finding ->
                            ValidationError.FULL_MEMBER_ORDER_UNAVAILABLE.code().equals(finding.code())))) unavailable = true;
                    var lostArray = lostArrays.get(mapping.mappingId());
                    if (lostArray != null) {
                        findings.add(lostArray);
                        unavailable = true;
                    }
                    var history = ValidationHistoryInput.requiredInput(output, scope, mapping, confirmed);
                    if (history != null) {
                        findings.add(new ValidationEvaluation.Finding(ValidationError.FULL_HISTORY_INPUT_UNAVAILABLE.code(),
                                Map.of("node", history.node(), "field", history.field())));
                        unavailable = true;
                    }
                    var lost = droppedWriteKey(scope, output, mapping, confirmed);
                    if (lost.isPresent()) {
                        findings.add(lost.orElseThrow());
                        unavailable = true;
                    }
                    if (request.method() == ValidationMethod.COUNT && scope.join(mapping.mappingId()) != null) {
                        for (var input : inputs) {
                            var missing = ValidationInputPlan.missingInnerRead(input, evidence);
                            if (missing != null) {
                                findings.add(missing);
                                unavailable = true;
                            }
                        }
                    }
                    if (enabled && (request.previous() == null || !request.previous().hasOperatorBindings())) {
                        var order = ValidationInputPlan.writeOrder(scope, output, mapping, confirmed, inputs);
                        if (order != null) {
                            findings.add(order);
                            unavailable = true;
                        }
                    }
                    var capacity = enabled ? ValidationInputPlan.unionCapacity(scope, output, mapping, confirmed, inputs,
                            request.previous() == null || !request.previous().hasOperatorBindings()) : null;
                    if (capacity != null) {
                        findings.add(capacity);
                        unavailable = true;
                    }
                    if (!unavailable && !hasRelationFindings) findings.add(new ValidationEvaluation.Finding(ValidationError.FULL_BINDING_UNVERIFIED.code(),
                            Map.of("node", output.output().id(), "field", "output")));
                }
                var bound=pinned.get(mapping.mappingId());
                if (bound!=null && !inputs.isEmpty()) {
                    var verified=new ArrayList<ValidationEvaluation.Input>();
                    for(var input:inputs){
                        var strategy=switch(input.role()){
                            case "SOURCE" -> bound.operator().source().strategy().name();
                            case "TARGET" -> bound.operator().target().strategy().name();
                            default -> bound.operator().branches().stream().filter(branch->branch.table().sourceId().equals(input.sourceId())
                                    && branch.table().table().equals(input.table())).map(branch->branch.read().strategy().name())
                                    .findFirst().orElse(bound.operator().relations().isEmpty()?null:"LOOKUP");
                        };
                        verified.add(strategy(input,strategy));
                    }
                    inputs=List.copyOf(verified);
                }
                var source=operatorSide(scope,bound==null?mapping.source():bound.source(),inputs.isEmpty()?null:inputs.getFirst(),true,List.of());
                var targetTable = bound == null ? mapping.target() : bound.target();
                List<String> writeKey = output.sync() == null || output.sync().writeMode() == WriteMode.APPEND
                        || request.method() == ValidationMethod.COUNT || unavailable ? List.of()
                        : output.sync().matchFieldsForTable(targetTable.table()).orElse(List.of());
                var target=operatorSide(scope,targetTable,inputs.isEmpty() ? null : inputs.getLast(),false,writeKey);
                // Preserve specific refusals ahead of relationship evidence, then report unbound key fields.
                int relationIndex = findings.size();
                var confirmation = request.confirmations().get(mapping.mappingId());
                if (confirmation != null && bound==null && ordinal == null && !lostArrays.containsKey(mapping.mappingId())) {
                    for (var pair : confirmation.fields()) {
                        requireObservedField(source,pair.source(),findings);
                        requireObservedField(target,pair.target(),findings);
                    }
                }
                for (var input : inputs) {
                    projected += ValidationInputPlan.bytes(input);
                    var reason = ValidationInputPlan.refusal(request.method(),input);
                    if (reason != null) {
                        findings.add(new ValidationEvaluation.Finding(reason.code(),Map.of("node",input.sourceId(),"table",input.table())));
                        unavailable = true;
                    }
                }
                var relations=evidence==null?List.<ValidationEvaluation.Relation>of():evidence.relations();
                projected+=replayRules.stream().mapToLong(rule->256L+2L*(rule.node().length()+rule.kind().length()+rule.digest().length())).sum();
                projected+=projectionBytes(source)+projectionBytes(target);
                if(evidence!=null)projected+=evidence.retainedBytes();
                projected+=findings.stream().flatMap(finding->finding.params().values().stream()).mapToLong(value->96L+2L*value.length()).sum();
                if (hasRelationFindings) findings.addAll(relationIndex, evidence.findings());
                if(projected>8L*1024*1024)throw new io.tapstate.core.common.TapstateException(ValidationError.VALUE_LIMIT_EXCEEDED,
                        Map.of("limit","validation.evaluationProjection"),null);
                var readiness = ValidationEvaluation.Readiness.NOT_CHECKED;
                if (unavailable) readiness = ValidationEvaluation.Readiness.UNAVAILABLE;
                else if (compiled != null && request.inspectMetadata()) readiness = ValidationEvaluation.Readiness.AVAILABLE;
                else if (!enabled) readiness = ValidationEvaluation.Readiness.WRITE_DISABLED;
                else if (needsConfirmation && !hasRelationFindings) readiness = ValidationEvaluation.Readiness.KEY_CONFIRMATION_REQUIRED;
                mappings.add(new ValidationEvaluation.Mapping(mapping.mappingId(), source, target, readiness,
                        findings, relations, replayRules, inputs));
            }
            var byId=new HashMap<String,ValidationEvaluation.Mapping>();mappings.forEach(mapping->byId.put(mapping.id(),mapping));
            var ordered=request.choices().stream().map(choice->byId.get(choice.mappingId())).toList();
            var view=new ValidationEvaluation.View(request.method().name(),Long.toString(scope.declarations().original().configurationRevision()),
                    compiled==null?null:Long.toString(compiled.comparison().mappingRevision()),compiled==null?null:compiled.fingerprint(),ordered,
                    "INITIAL_SYNC_FINISHED_AND_BOTH_SIDES_STABLE","READ_OBSERVATIONS_NO_COMMON_TIME_SNAPSHOT",context.get());
            return new Evaluated(scope,view,compiled==null?null:compiled.comparison());
        }catch(RuntimeException|Error failed){scope.close();throw failed;}
    }
    private static ValidationEvaluation.Input strategy(ValidationEvaluation.Input input,String strategy){
        return new ValidationEvaluation.Input(input.role(),input.sourceId(),input.database(),input.schema(),input.table(),
                input.artifactHash(),input.present(),input.partitionCount(),input.batchCount(),input.batchRead(),
                input.advancedQuery(),input.indexQuery(),input.declaredKeys(),strategy);
    }

    private static boolean sameSelection(ValidationEvaluation.Request request) {
        var previous=request.previous().mappings();
        if(request.choices().size()!=previous.size())return false;
        for(int i=0;i<previous.size();i++) {
            var mapping=previous.get(i);
            var choice=request.choices().get(i);
            if(!mapping.mappingId().equals(choice.mappingId()) || !mapping.outputId().equals(choice.outputId())
                    || !mapping.source().sourceId().equals(choice.sourceId()) || !mapping.source().table().equals(choice.table()))return false;
            if(request.method()==ValidationMethod.COUNT)continue;
            var confirmed=request.confirmations().get(mapping.mappingId());
            if(confirmed==null)return false;
            var keys=ValidationOperatorProgram.keys(mapping);
            String id=mapping.operator()==null?keys.confirmationId():ValidationOperatorProgram.confirmation(mapping.operator()).toString();
            if(!confirmed.id().toString().equals(id) || confirmed.fields().size()!=keys.sourcePaths().size())return false;
            for(int part=0;part<confirmed.fields().size();part++){
                var pair=confirmed.fields().get(part);
                if(!keys.sourcePaths().get(part).equals(List.of(pair.source()))
                        || !keys.targetPaths().get(part).equals(List.of(pair.target())))return false;
            }
        }
        return true;
    }

    private static ValidationEvaluation.Finding lostArray(NativeValidationMetadata.Scope scope, ValidationTaskSpec.Mapping mapping) {
        var output = scope.declarations().mapping(mapping.mappingId());
        if (output.routes().size() != 1 || output.sync() == null) return null;
        var steps = output.routes().getFirst().steps();
        for (int index = 1; index < steps.size(); index++) {
            if (!(steps.get(index).body() instanceof TransformBody.Unwind unwind)) continue;
            var step = steps.get(index - 1);
            if (!(step.body() instanceof TransformBody.MapProjection map) || !ValidationSelectedDeclarations.staticMap(step))
                return null;
            String field = unwind.path();
            var rule = map.fields().get(field);
            // A replacement under the original name is still an input, even if its old value was renamed.
            if (!(rule instanceof FieldRule.Drop) && (rule != null || !renames(map, field))) return null;
            for (var prior : steps.subList(0, index - 1)) {
                if (prior.body() instanceof TransformBody.Filter) continue;
                if (!(prior.body() instanceof TransformBody.MapProjection projection)
                        || !ValidationSelectedDeclarations.staticMap(prior)
                        || projection.fields().containsKey(field) || renames(projection, field)) return null;
            }
            var inputs = scope.inputs(mapping.mappingId());
            if (inputs.isEmpty() || !Boolean.TRUE.equals(inputs.getFirst().present())) return null;
            var source = scope.operatorModel(mapping.source());
            if (source == null || !source.artifactHash().equals(inputs.getFirst().artifactHash())
                    || source.model().model().fields().stream().noneMatch(column -> column.name().equals(field)
                    && column.type() == io.tapstate.core.common.TapstateType.ARRAY)) return null;
            return new ValidationEvaluation.Finding(ValidationError.FULL_ARRAY_SHAPE_UNAVAILABLE.code(),
                    Map.of("node", steps.get(index).id(), "field", field));
        }
        return null;
    }

    private static boolean renames(TransformBody.MapProjection map, String field) {
        return map.fields().values().stream().anyMatch(value -> value instanceof FieldRule.Rename rename
                && rename.sourceField().equals(field));
    }

    /** Only an explicit, unchanged write identity can prove a drop is fatal for this mapping. */
    private static Optional<ValidationEvaluation.Finding> droppedWriteKey(NativeValidationMetadata.Scope scope,
            ValidationDeclarations.Inspection output, ValidationTaskSpec.Mapping mapping, ValidationTaskCompiler.Confirmation confirmed) {
        var step = ValidationSelectedDeclarations.singleOperator(output).orElse(null);
        if (step == null || output.routes().size() != 1 || output.sync().writeMode() == WriteMode.APPEND
                || !(step.body() instanceof TransformBody.MapProjection map) || !ValidationSelectedDeclarations.staticMap(step))
            return Optional.empty();
        var keys = output.sync().matchFieldsForTable(mapping.target().table()).orElse(List.of());
        var dropped = keys.stream().filter(key -> map.fields().get(key) instanceof FieldRule.Drop).findFirst();
        if (dropped.isEmpty()) return Optional.empty();
        if (scope.method() != ValidationMethod.COUNT && (confirmed == null
                || !keys.equals(confirmed.fields().stream().map(ValidationTaskCompiler.Pair::source).toList())
                || !keys.equals(confirmed.fields().stream().map(ValidationTaskCompiler.Pair::target).toList()))) return Optional.empty();
        var inputs = scope.inputs(mapping.mappingId());
        if (inputs.size() != 2 || inputs.stream().anyMatch(input -> !Boolean.TRUE.equals(input.present())
                || input.declaredKeys().stream().noneMatch(index -> index.fields().equals(keys)))) return Optional.empty();
        for (var table : List.of(mapping.source(), mapping.target())) {
            var model = scope.operatorModel(table);
            if (model == null || !model.model().model().primaryKey().equals(keys)) return Optional.empty();
        }
        return Optional.of(new ValidationEvaluation.Finding(ValidationError.FULL_OUTPUT_IDENTITY_UNAVAILABLE.code(),
                Map.of("node", step.id(), "field", dropped.orElseThrow())));
    }

    private static Set<String> rejectedScripts(NativeValidationMetadata.Scope scope) {
        var scripts = new HashMap<String, Boolean>();
        for (var mapping : scope.declarations().operatorMappings()) {
            var output = scope.declarations().mapping(mapping.mappingId());
            for (var step : output.steps().values()) {
                if (step.body() instanceof TransformBody.Js js)
                    scripts.computeIfAbsent(step.id(), ignored -> ValidationScript.canReplay(js.script()));
            }
        }
        scripts.values().removeIf(Boolean.TRUE::equals);
        return scripts.keySet();
    }

    private static List<ValidationEvaluation.ReplayRule> replayRules(ValidationDeclarations.Inspection output,
            List<ValidationEvaluation.Finding> findings, Set<String> rejectedScripts, boolean enabled) {
        var evidence=new ArrayList<ValidationEvaluation.ReplayRule>();
        output.steps().values().stream().sorted(Comparator.comparing(io.tapstate.core.model.Step.Inline::id)).forEach(step->{
            if(step.body() instanceof io.tapstate.core.model.TransformBody.Js script){
                evidence.add(new ValidationEvaluation.ReplayRule(step.id(),"JS",
                        io.tapstate.core.model.canonical.CanonicalHash.ofText(script.script())));
                if (!enabled || rejectedScripts.contains(step.id())) findings.add(new ValidationEvaluation.Finding(ValidationError.FULL_REPLAY_UNAVAILABLE.code(),Map.of("node",step.id())));
            }
        });
        return evidence;
    }
    private static ValidationEvaluation.Finding writesDisabled(String pipeline){
        return new ValidationEvaluation.Finding(ValidationError.FULL_WRITE_DISABLED.code(),Map.of("pipeline",pipeline));
    }
    private static boolean missingNativeCount(NativeValidationMetadata.Side side){
        return side.countCapabilities()!=null&&side.countOperation()==null;
    }
    private static void addCountFinding(List<ValidationEvaluation.Finding> findings,ValidationTaskSpec.Table table,NativeValidationMetadata.Side side){
        if(!missingNativeCount(side))return;
        if(side.countCapabilities().hasRowReader())
            findings.add(new ValidationEvaluation.Finding(ValidationError.FULL_BINDING_UNVERIFIED.code(),
                    Map.of("node",table.nodeId(),"field",table.table())));
        else findings.add(new ValidationEvaluation.Finding(ValidationError.FULL_EXACT_COUNT_UNAVAILABLE.code(),
                Map.of("node",table.nodeId(),"table",table.table())));
    }
    private static final class Evaluated extends ValidationEvaluation {
        private final NativeValidationMetadata.Scope scope;private View retained;private ValidationTaskSpec comparison;
        private Evaluated(NativeValidationMetadata.Scope scope,View view,ValidationTaskSpec comparison){this.scope=scope;this.retained=view;this.comparison=comparison;}
        @Override public View view(){requireCurrent();return retained;}
        @Override public Optional<ValidationTaskSpec> comparison(){requireCurrent();return Optional.ofNullable(comparison);}
        @Override public UUID parentGeneration(){requireCurrent();return scope.declarations().original().parentGeneration();}
        @Override public void requireCurrent(){scope.require();}
        @Override public void close(){retained=null;comparison=null;scope.close();}
    }
    private static void requireObservedField(ValidationEvaluation.Side side, String field, List<ValidationEvaluation.Finding> findings) {
        if (side.fields().stream().noneMatch(value -> value.name().equals(field) && value.keyDomain() != null)) {
            findings.add(new ValidationEvaluation.Finding(ValidationError.FULL_BINDING_UNVERIFIED.code(),
                    Map.of("node",side.nodeId(),"field",field)));
        }
    }

    private static ValidationEvaluation.Side operatorSide(NativeValidationMetadata.Scope scope, ValidationTaskSpec.Table table,
                                                           ValidationEvaluation.Input input, boolean source, List<String> writeKey) {
        if (input == null || !Boolean.TRUE.equals(input.present())) return side(table,null,source);
        var observed = scope.modelFor(table);
        if (observed.isEmpty()) {
            String count = input.partitionCount() && "NATIVE_COUNT".equals(input.readCandidate()) ? "PARTITION_FILTER" : null;
            return new ValidationEvaluation.Side(table.nodeId(),table.sourceId(),table.database(),table.schema(),table.table(),
                    table.modelVersion(),table.codecBinding(),count,List.of(),List.of(),!source);
        }
        var discovery = observed.orElseThrow();
        var model = discovery.table();
        var rules = ValidationKeyMetadata.describe(model);
        var fields = model.fields().stream().map(field -> new ValidationEvaluation.Field(field.name(),field.type().name(),
                rules.fields().containsKey(field.name()) ? rules.fields().get(field.name()).domain().name() : null,
                rules.unavailable().get(field.name()))).toList();
        var candidates = new ArrayList<ValidationEvaluation.Candidate>();
        // A declared match is distinct from a physical key. Keep both origins when the current facts agree.
        boolean knownWriteKey = !writeKey.isEmpty() && model.primaryKey().equals(writeKey)
                && rules.fields().keySet().containsAll(writeKey)
                && input.declaredKeys().stream().anyMatch(index -> index.primary() && index.fields().equals(writeKey));
        if (knownWriteKey) candidates.add(new ValidationEvaluation.Candidate(
                ValidationKeyRecommendations.Origin.PIPELINE_WRITE.name(), writeKey, List.of()));
        // Rank the projection only. Preserve the physical evidence and each index's component order.
        var indexes = new ArrayList<>(input.declaredKeys());
        indexes.sort(Comparator.comparing(ValidationEvaluation.Index::primary).reversed()
                .thenComparing(ValidationEvaluation.Index::fields, NativeValidationEvaluation::compareFields));
        for (var index : indexes) {
            var issues = new ArrayList<String>();
            if (!index.primary()) issues.add(ValidationKeyRecommendations.Issue.INDEX_COVERAGE_REQUIRED.name());
            if (!rules.fields().keySet().containsAll(index.fields())) issues.add(ValidationKeyRecommendations.Issue.KEY_RULE_REQUIRED.name());
            candidates.add(new ValidationEvaluation.Candidate(index.primary() ? "PRIMARY_KEY" : "UNIQUE_INDEX",index.fields(),issues));
        }
        return new ValidationEvaluation.Side(table.nodeId(),table.sourceId(),table.database(),table.schema(),table.table(),
                table.modelVersion()==null ? "discovery:" + discovery.generation() : table.modelVersion(),table.codecBinding(),null,fields,candidates,!source && !knownWriteKey);
    }
    private static int compareFields(List<String> left, List<String> right) {
        for (int i = 0; i < Math.min(left.size(), right.size()); i++) {
            int order = left.get(i).compareTo(right.get(i));
            if (order != 0) return order;
        }
        return Integer.compare(left.size(), right.size());
    }
    private static ValidationEvaluation.Side side(ValidationTaskSpec.Table table,NativeValidationMetadata.Side observed,boolean source){
        if (observed == null) return new ValidationEvaluation.Side(table.nodeId(), table.sourceId(), table.database(), table.schema(),
                table.table(), table.modelVersion(), table.codecBinding(), null, List.of(), List.of(), !source);
        if(observed.model()==null)return new ValidationEvaluation.Side(table.nodeId(),table.sourceId(),table.database(),table.schema(),table.table(),null,null,
                observed.countOperation()==null?null:observed.countOperation().name(),List.of(),List.of(),!source);
        var model=observed.model().model();var rules=ValidationKeyMetadata.describe(model);
        var fields=model.fields().stream().map(field->new ValidationEvaluation.Field(field.name(),field.type().name(),
                rules.fields().containsKey(field.name())?rules.fields().get(field.name()).domain().name():null,rules.unavailable().get(field.name()))).toList();
        var domains=new HashMap<String,ValidationKey.Kind>();rules.fields().forEach((name,rule)->domains.put(name,rule.domain()));
        // Current independent metadata cannot establish the original production write-model binding.
        var recommended=ValidationKeyRecommendations.recommend("mapping",model,domains,model,domains,Optional.empty(),ValidationKeyRecommendations.Limits.defaults());
        var candidates=recommended.sourceCandidates().stream().map(candidate->new ValidationEvaluation.Candidate(candidate.origin().name(),candidate.fields(),
                candidate.issues().stream().map(Enum::name).sorted().toList())).toList();
        return new ValidationEvaluation.Side(table.nodeId(),table.sourceId(),table.database(),table.schema(),table.table(),observed.model().binding().modelVersion(),
                observed.model().binding().codecBinding(),null,fields,candidates,!source);
    }
    private static long projectionBytes(ValidationEvaluation.Side side){
        long bytes=1024L;for(var field:side.fields())bytes+=512L+2L*field.name().length();
        for(var candidate:side.candidates()){bytes+=512L;for(var field:candidate.fields())bytes+=128L+2L*field.length();}return bytes;
    }
}
