package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.RollupFold;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.validation.*;
import io.tapstate.runtime.engine.validation.*;
import io.tapstate.spi.store.ValidationRowCursor;
import java.time.Clock;
import java.util.*;

import static io.tapstate.app.ValidationOperatorProgram.ROW;

/** Per-output tree over frozen physical sources. Each child opens its own bounded equality lookup. */
final class ValidationNestedProgram {
    static final long COUNT_SCRATCH_BYTES = 16L * 1024 * 1024;
    @FunctionalInterface interface Open {
        ValidationRowCursor read(ValidationOperatorBinding.Relation relation, ValidationKey key);
    }
    private final ValidationNestRelations.Plan plan;
    private final ValidationTaskSpec.Mapping mapping;
    private final ValidationStaticMap identity;
    private final Optional<ValidationNestFilter> filter;
    private final Optional<ValidationLinearRules> prefix;
    private final RollupFold.Validation rollups;
    private final ValidationNestTree.RootStages rootStages;
    private final Map<List<String>, ValidationNestTree.Contribution> contributions;
    private final Map<List<String>,ValidationOperatorBinding.Relation> paths = new HashMap<>();

    ValidationNestedProgram(ValidationSavedDeclarations saved, ValidationTaskSpec.Mapping mapping) {
        this(saved, mapping, new RollupFold.Validation(), () -> {});
    }

    ValidationNestedProgram(ValidationSavedDeclarations saved, ValidationTaskSpec.Mapping mapping,
            RollupFold.Validation rollups, Runnable authorized) {
        this.mapping = mapping;
        this.rollups = rollups;
        contributions = saved.nestContributions.getOrDefault(mapping.mappingId(), Map.of());
        for (var contribution : contributions.values()) for (var spec : contribution.rollups()) {
            authorized.run();
            rollups.prepare(spec);
        }
        var declaration = ValidationNestPreflight.declare(saved.mapping(mapping.mappingId()),mapping,saved.artifacts())
                .orElseThrow(ValidationNestedProgram::invalid);
        prefix = declaration.prefix().isEmpty() ? Optional.empty()
                : Optional.of(ValidationLinearRules.compile(mapping.outputId(), declaration.prefix(), ValidationOperatorProgram.LIMITS));
        long prefixBytes = prefix.map(program -> program.retainedBytes() + 5L * ROW.bytes()).orElse(0L);
        rootStages = new ValidationNestTree.RootStages(declaration.firstStageChildren(),
                declaration.outputMap().map(step -> ValidationStaticMap.compile(step.id(), (TransformBody.MapProjection) step.body(), ROW)),
                prefixBytes);
        filter = declaration.filters().isEmpty() ? Optional.empty()
                : Optional.of(ValidationNestFilter.compile(declaration.filters(), ValidationOperatorProgram.LIMITS.predicate()));
        var metadata = new HashMap<String,ValidationNestRelations.Metadata>();
        metadata.put(declaration.root().from(),metadata(mapping.operator().source().physicalKey()));
        var prefixes = new HashMap<String,List<String>>();
        for (var relation : mapping.operator().relations()) {
            var table = relation.source();
            var alias = table.nodeId();
            var expected = declaration.inputs().get(alias);
            if (expected==null || !table.sourceId().equals(expected.sourceId()) || !table.table().equals(expected.table())
                    || !Objects.equals(table.database(),expected.database()) || !Objects.equals(table.schema(),expected.schema()))
                throw invalid();
            metadata.put(alias,metadata(relation.sourcePhysicalKey()));
            var path = new ArrayList<String>();
            if (relation.parentId()!=null) path.addAll(prefixes.get(relation.parentId()));
            path.addAll(relation.path());
            prefixes.put(relation.id(),List.copyOf(path));
            if (paths.put(List.copyOf(path),relation)!=null) throw invalid();
        }
        plan = ValidationNestRelations.compileFull(declaration.step().id(),declaration.root(),declaration.inputs().keySet(),
                metadata,new ValidationNestRelations.Limits(64,32,512*1024));
        identity = ValidationStaticMap.compile(plan.node(),new TransformBody.MapProjection(Map.of()),ROW);
    }

    private static ValidationNestRelations.Metadata metadata(List<ValidationKeyBinding.Component> fields) {
        return new ValidationNestRelations.Metadata(fields.stream().map(key->key.path().getFirst()).toList(),List.of());
    }

    ValidationRootCheck check(ValidationObservation root, ValidationOrderedMerge.Pair pair, ValidationMethod method,
                              Clock clock, Runnable guard, Open open, Optional<ValidationFieldCheck.GeneratedId> generated) {
        var source = key(mapping.operator().source().physicalKey());
        var target = key(mapping.operator().target().physicalKey());
        var tree = tree(root.run(), source, open, generated);
        return tree.readOrdered(root, pair, method, clock, guard, (context, raw) -> rootRow(context, source, raw, guard),
                raw -> new ValidationRootReader.Target(raw, physical(mapping.target(), target, raw)));
    }

    java.util.function.ToLongFunction<ValidationValues.Row> count(ValidationRunIdentity run, String sourceReadId,
            Clock clock, Runnable guard, Open open) {
        var source = key(mapping.operator().source().physicalKey());
        var tree = tree(run, source, open, Optional.empty());
        return raw -> {
            var physical = physical(mapping.source(), source, raw);
            var observation = new ValidationObservation(run,
                    new ValidationRoot(mapping.mappingId(), mapping.outputId(), physical.actualKey(), List.of()), 1);
            return tree.countParticipation(observation, sourceReadId, raw, clock, guard,
                    (context, parent) -> rootRow(context, source, parent, guard)) ? 1 : 0;
        };
    }

    private ValidationNestTree tree(ValidationRunIdentity run, ValidationKeyBinding source, Open open,
            Optional<ValidationFieldCheck.GeneratedId> generated) {
        var bindings = new LinkedHashMap<List<String>, ValidationNestTree.Binding>();
        bind(plan.children(),bindings,open);
        if (bindings.size()!=paths.size()) throw invalid();
        return ValidationNestTree.forFull(new ValidationNestObjectProjection.Scope(run,mapping.mappingId(),mapping.outputId()),
                plan,new ValidationNestObjectProjection.RootKeys(source,source),bindings,
                new ValidationNestTree.Limits(ROW, COUNT_SCRATCH_BYTES, 64L*1024*1024,100000,256,4096,32,4096,
                        new ValidationRootCheck.Limits(256L*1024,256,256,256,8)), Set.of("object","json","array"),
                String::equals, generated, contributions, filter, rollups, rootStages);
    }

    private void bind(List<ValidationNestRelations.Relation> children, Map<List<String>,ValidationNestTree.Binding> bindings, Open open) {
        for (var child : children) {
            var relation=paths.get(child.treePath());
            if (relation==null || !relation.source().nodeId().equals(child.alias())
                    || !relation.shape().name().equals(ValidationNestPreflight.shape(child.shape()))) throw invalid();
            var lookup=new ValidationNestLookupBinding(plan.node(),child,relation.parentKey(),key(relation.lookupKey()),ROW);
            var physical=key(relation.sourcePhysicalKey());
            var array=child.shape()==EmbedAs.ARRAY ? Optional.of(new ValidationNestTree.ArrayKeys(physical,
                    key(relation.sourceMemberKey()),key(relation.targetMemberKey()),Optional.of(physical))) :
                    Optional.<ValidationNestTree.ArrayKeys>empty();
            var flatKey = child.shape() == EmbedAs.FLAT && !relation.targetMemberKey().isEmpty()
                    ? Optional.of(new ValidationNestTree.FlatKeys(key(relation.sourceMemberKey()), key(relation.targetMemberKey())))
                    : Optional.<ValidationNestTree.FlatKeys>empty();
            bindings.put(child.treePath(),new ValidationNestTree.Binding(lookup,request->
                    new ValidationRootReader.Query(UUID.randomUUID().toString(),"pdk-relation-v1",()->open.read(relation,request.key())),
                    (context,raw)->row(relation.source(),physical,raw),array,flatKey));
            bind(child.children(),bindings,open);
        }
    }

    private ValidationNestTree.Row rootRow(ValidationNestTree.Context context, ValidationKeyBinding binding,
            ValidationValues.Row raw, Runnable guard) {
        if (prefix.isEmpty()) return row(mapping.source(), binding, raw);
        var identity = new ValidationLinearRules.Identity(context.root().run(), mapping.mappingId(), mapping.outputId(), binding, binding);
        var classified = prefix.orElseThrow().classify(raw, physical(mapping.source(), binding, raw),
                context.root(), identity, guard);
        var projected = this.identity.apply(classified.row().working(), List.of());
        var side = new ValidationRelationReader.Evaluation(classified.row().disposition(), projected.row(), classified.row().physical());
        return new ValidationNestTree.Row(new ValidationRootReader.Source(side, classified.uncertainty(), classified.evidence()), projected);
    }

    private ValidationNestTree.Row row(ValidationTaskSpec.Table table,ValidationKeyBinding binding,ValidationValues.Row raw) {
        var view=identity.apply(raw,List.of());
        return new ValidationNestTree.Row(new ValidationRootReader.Source(new ValidationRelationReader.Evaluation(
                ValidationRelationRows.Disposition.INCLUDED,view.row(),Optional.of(physical(table,binding,raw))),List.of()),view);
    }

    private static ValidationPhysicalIdentity physical(ValidationTaskSpec.Table table,ValidationKeyBinding binding,ValidationValues.Row raw) {
        if (!(binding.read(raw) instanceof ValidationKeyBinding.Bound bound)) throw invalid();
        return new ValidationPhysicalIdentity(table.sourceId(),table.database(),table.schema(),table.table(),
                binding.components().stream().map(ValidationKeyBinding.Component::path).toList(),bound.key());
    }

    private static ValidationKeyBinding key(List<ValidationKeyBinding.Component> fields) {
        return new ValidationKeyBinding("nest-input",fields,Set.of(),ROW);
    }

    private static TapstateException invalid() {
        return new TapstateException(ValidationError.INVALID_CONTRACT,Map.of("field","nest.binding"),null);
    }
}
