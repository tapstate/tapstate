package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.RollupFold;
import io.tapstate.core.dsl.UnwindWriteKeys;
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
    private final Map<List<String>,List<ValidationOperatorBinding.Relation>> paths = new HashMap<>();
    private final ValidationNestBranches branches;
    private final TransformBody.Unwind expansion;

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
        var steps = ValidationSelectedDeclarations.nestRoute(saved.mapping(mapping.mappingId()));
        expansion = ValidationNestExpansion.shape(steps) ? (TransformBody.Unwind) steps.getLast().body() : null;
        prefix = declaration.prefix().isEmpty() ? Optional.empty()
                : Optional.of(ValidationLinearRules.compile(mapping.outputId(), declaration.prefix(), ValidationOperatorProgram.LIMITS));
        long prefixBytes = prefix.map(program -> program.retainedBytes() + 5L * ROW.bytes()).orElse(0L);
        branches = declaration.branches();
        rootStages = new ValidationNestTree.RootStages(declaration.firstStageChildren(),
                declaration.outputMap().filter(step -> branches.selection().isEmpty()).map(step -> ValidationStaticMap.compile(step.id(), (TransformBody.MapProjection) step.body(), ROW)),
                prefixBytes, branches.selection().map(selection -> projection(selection,declaration.outputMap().orElseThrow().id(),
                        (TransformBody.MapProjection) declaration.outputMap().orElseThrow().body())));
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
            if (!branches.parts().isEmpty() && (!branches.parts().containsKey(alias) || metadata.containsKey(alias))) throw invalid();
            metadata.put(alias,metadata(relation.sourcePhysicalKey()));
            var path = new ArrayList<String>();
            if (relation.parentId()!=null) path.addAll(prefixes.get(relation.parentId()));
            path.addAll(relation.path());
            prefixes.put(relation.id(),List.copyOf(path));
            var group = paths.computeIfAbsent(List.copyOf(path), ignored -> new ArrayList<>());
            if (!group.isEmpty() && branches.parts().isEmpty()) throw invalid();
            group.add(relation);
        }
        if (!metadata.keySet().containsAll(branches.parts().keySet())) throw invalid();
        plan = ValidationNestRelations.compileFull(declaration.step().id(),declaration.root(),declaration.inputs().keySet(),
                metadata,new ValidationNestRelations.Limits(64,32,512L*1024));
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
            if (expansion != null) {
                // The tree guards the locator. A separate display index must not overwrite a parent field either.
                if (expansion.elementKey() != null && expansion.includeArrayIndex() != null
                        && raw.fields().containsKey(expansion.includeArrayIndex()))
                    throw new TapstateException(ValidationError.READ_FAILED, Map.of("table", mapping.source().table()), null);
                return tree.countExpandedMembers(observation, sourceReadId, raw, clock, guard,
                        (context, parent) -> rootRow(context, source, parent, guard), UnwindWriteKeys.elementLocator(expansion));
            }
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
            var inputs=paths.get(child.treePath());
            if (inputs==null) throw invalid();
            var relation=inputs.getFirst();
            if ( !relation.source().nodeId().equals(child.alias())
                    || !relation.shape().name().equals(ValidationNestPreflight.shape(child.shape()))) throw invalid();
            var lookup=new ValidationNestLookupBinding(plan.node(),child,relation.parentKey(),key(relation.lookupKey()),ROW);
            Open member = (input, parent) -> new MemberRows(child.treePath(), open.read(input, parent));
            if (!branches.parts().isEmpty()) {
                if (inputs.stream().anyMatch(part -> !branches.parts().get(part.source().nodeId()).alias().equals(child.alias())))
                    throw invalid();
                bindings.put(child.treePath(),tagged(lookup,inputs,member));
                continue;
            }
            var physical=key(relation.sourcePhysicalKey());
            var array=child.shape()==EmbedAs.ARRAY ? Optional.of(new ValidationNestTree.ArrayKeys(physical,
                    key(relation.sourceMemberKey()),key(relation.targetMemberKey()),Optional.of(physical))) :
                    Optional.<ValidationNestTree.ArrayKeys>empty();
            var flatKey = child.shape() == EmbedAs.FLAT && !relation.targetMemberKey().isEmpty()
                    ? Optional.of(new ValidationNestTree.FlatKeys(key(relation.sourceMemberKey()), key(relation.targetMemberKey())))
                    : Optional.<ValidationNestTree.FlatKeys>empty();
            bindings.put(child.treePath(),new ValidationNestTree.Binding(lookup,request->
                    new ValidationRootReader.Query(UUID.randomUUID().toString(),"pdk-relation-v1",()->member.read(relation,request.key())),
                    (context,raw)->row(relation.source(),physical,raw),array,flatKey));
            bind(child.children(),bindings,open);
        }
    }

    /** The connector sees only the physical row. Qualify its field once at the owning lookup. */
    private record MemberRows(List<String> path, ValidationRowCursor rows) implements ValidationRowCursor {
        @Override public Optional<Row> next() {
            try {
                return rows.next();
            } catch (TapstateException failure) {
                if (failure.code() != ValidationError.CODEC_VALUE_UNAVAILABLE && failure.code() != ValidationError.CODEC_FAILED)
                    throw failure;
                var args = new LinkedHashMap<>(failure.args());
                args.put("field", String.join("/", path) + "/" + args.get("field"));
                throw new TapstateException(failure.code(), args, failure);
            }
        }

        @Override public void close() { rows.close(); }
    }

    /** A single logical array stream. Only one physical cursor is live at a time. */
    private final class BranchRows implements ValidationRowCursor {
        private final Iterator<ValidationOperatorBinding.Relation> remaining;
        private final Open open;
        private final ValidationKey lookup;
        private ValidationOperatorBinding.Relation current;
        private ValidationRowCursor cursor;
        private ValidationStaticMap projection;
        private long localOrdinal, delivered;

        BranchRows(List<ValidationOperatorBinding.Relation> inputs, Open open, ValidationKey lookup) {
            this.remaining = inputs.iterator();
            this.open = open;
            this.lookup = lookup;
        }

        @Override public Optional<Row> next() {
            while (true) {
                if (cursor==null) {
                    if (!remaining.hasNext()) return Optional.empty();
                    current = remaining.next();
                    var part = branches.parts().get(current.source().nodeId());
                    projection = ValidationStaticMap.compile(current.source().nodeId(),
                            new TransformBody.MapProjection(Map.of(part.field(),io.tapstate.core.model.FieldRule.literal(part.tag()))),ROW);
                    cursor = open.read(current,lookup);
                    localOrdinal = 0;
                }
                var next = cursor.next();
                if (next.isEmpty()) {
                    close();
                    continue;
                }
                var borrowed = next.orElseThrow();
                if (borrowed.ordinal()!=localOrdinal++) {
                    borrowed.close();
                    throw new TapstateException(ValidationError.READ_PROTOCOL_VIOLATION,Map.of("table",current.source().table()),null);
                }
                long ordinal = delivered++;
                return Optional.of(new Row() {
                    @Override public long ordinal() { return ordinal; }
                    @Override public ValidationValues.Row values() { return borrowed.values(); }
                    @Override public void close() { borrowed.close(); }
                });
            }
        }

        ValidationNestTree.Row classify(ValidationValues.Row raw) {
            var physical = physical(current.source(),key(current.sourcePhysicalKey()),raw);
            var view = projection.apply(raw,List.of());
            return new ValidationNestTree.Row(new ValidationRootReader.Source(new ValidationRelationReader.Evaluation(
                    ValidationRelationRows.Disposition.INCLUDED,view.row(),Optional.of(physical)),List.of()),view);
        }

        @Override public void close() {
            var reader = cursor;
            cursor = null;
            if (reader!=null) reader.close();
        }
    }

    private ValidationNestTree.Binding tagged(ValidationNestLookupBinding lookup, List<ValidationOperatorBinding.Relation> inputs, Open open) {
        var first = inputs.getFirst();
        for (var part : inputs) {
            String tag = branches.parts().get(part.source().nodeId()).tag();
            if (!part.id().equals("tag-"+io.tapstate.core.model.canonical.CanonicalHash.ofText(part.path().getLast()+"/"+tag))
                    || !part.sourceMemberKey().equals(first.sourceMemberKey()) || !part.targetMemberKey().equals(first.targetMemberKey())
                    || !part.sourcePhysicalKey().equals(first.sourcePhysicalKey()) || !part.lookupKey().equals(first.lookupKey())
                    || !part.parentKey().equals(first.parentKey()) || part.shape()!=first.shape()) throw invalid();
        }
        var scoped = new ArrayList<ValidationKeyBinding.Component>();
        scoped.add(first.sourceMemberKey().getFirst());
        scoped.addAll(first.sourcePhysicalKey());
        var rowKey = key(scoped);
        var keys = new ValidationNestTree.ArrayKeys(rowKey,key(first.sourceMemberKey()),key(first.targetMemberKey()),
                Optional.of(rowKey),true);
        // Bindings belong to one root. Each row is classified before the next pull.
        var stream = new BranchRows[1];
        return new ValidationNestTree.Binding(lookup, request ->
                new ValidationRootReader.Query(UUID.randomUUID().toString(),"tagged-array-v1",
                        () -> stream[0] = new BranchRows(inputs,open,request.key())),
                (context,raw) -> stream[0].classify(raw),Optional.of(keys));
    }

    private ValidationNestTree.MemberProjection projection(ValidationNestBranches.Selection selection, String stepId,
            TransformBody.MapProjection map) {
        var transform = io.tapstate.adapters.transform.StatelessTransforms.map(io.tapstate.adapters.transform.MapSpec.from(map));
        return new ValidationNestTree.MemberProjection(stepId,selection.path(),selection.output(),members -> {
            var values = ValidationReplay.plain(Map.of(selection.path(),members));
            var event = io.tapstate.core.event.Envelope.read(0,mapping.source().table(),values,null);
            return transform.transform(event).getFirst().after().get(selection.output());
        });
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
