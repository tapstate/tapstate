package io.tapstate.core.dsl;

import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.TransformResource;
import io.tapstate.core.model.ViewBlock;
import io.tapstate.core.model.RenameSpec;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.ServeResource;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.SyncElement;
import io.tapstate.core.model.TableRef;
import io.tapstate.core.model.TableRename;

import io.tapstate.core.sql.SqlFrontEnd;
import io.tapstate.core.sql.SqlFrontEndException;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The sink-side target-name gate (§8, X4). A {@code serve.sync} rename decides which table a sink
 * creates and writes, so two rules hold at validate time rather than at first write:
 *
 * <ul>
 *   <li>every rename must yield a name — an explicit map entry may not be blank, and a case transform may
 *       not consume the whole source name;</li>
 *   <li>only Union inputs or fully explicit legacy mappings in one sync may share a target name, and no two sync
 *       elements may claim one target name on one connection.</li>
 * </ul>
 *
 * <p>Check direct literal selections or the tables the pipeline's sources declare. Unknown
 * selections are checked at discovery. Literal map entries are checked even without a selection.
 */
public final class RenameRules {

    private RenameRules() {
    }

    static void validate(Collection<Resource> batch) {
        Map<String, Resource> byId = new LinkedHashMap<>();
        for (var resource : batch) byId.put(resource.id(), resource);
        for (var resource : batch) {
            if (resource instanceof PipelineResource pipeline) checkPipeline(pipeline, byId);
        }
    }

    /** Only a single explicitly selected Union can own a shared physical landing. */
    public static boolean servesUnion(PipelineResource pipeline) {
        return selectedUnion(pipeline, steps(pipeline, Map.of())) != null;
    }

    private static FromClause serveInputs(PipelineResource pipeline) {
        return switch (pipeline.serve()) {
            case null -> null;
            case ServeBlock.Inline inline -> inline.from();
            case ServeBlock.Use use -> use.from();
        };
    }

    private static Map<String, Step> steps(PipelineResource pipeline, Map<String, Resource> byId) {
        var result = new LinkedHashMap<String, Step>();
        if (pipeline.transforms() == null) return result;
        for (Step step : pipeline.transforms()) {
            if (step instanceof Step.Use use && byId.get(use.use()) instanceof TransformResource definition) {
                step = Step.inline(use.id(), use.from(), definition.body(), use.execution(), null);
            }
            result.put(step.id(), step);
        }
        return result;
    }

    private static FromRef viewInput(PipelineResource pipeline, String name) {
        return switch (pipeline.view()) {
            case null -> null;
            case ViewBlock.Inline view -> name.equals(view.id()) ? view.from() : null;
            case ViewBlock.Use view -> name.equals(view.id()) ? view.from() : null;
        };
    }

    private static Step selectedUnion(PipelineResource pipeline, Map<String, Step> steps) {
        if (!(serveInputs(pipeline) instanceof FromClause.Flow flow) || flow.refs().size() != 1) return null;
        FromRef ref = flow.refs().getFirst();
        var visited = new LinkedHashSet<String>();
        while (ref instanceof FromRef.Literal input && visited.add(input.ref())) {
            var view = viewInput(pipeline, input.ref());
            if (view != null) {
                ref = view;
                continue;
            }
            if (!(steps.get(input.ref()) instanceof Step.Inline step)) return null;
            if (step.body() instanceof TransformBody.Union) return step;
            if (!preservesTable(step) || !(step.from() instanceof FromClause.Flow inputs)
                    || inputs.refs().size() != 1) return null;
            ref = inputs.refs().getFirst();
        }
        return null;
    }

    private static boolean preservesTable(Step.Inline step) {
        return step.body() instanceof TransformBody.Filter || step.body() instanceof TransformBody.MapProjection
                || step.body() instanceof TransformBody.Unwind;
    }

    /** Assemblies publish the root or fact table. Their dependencies never share its landing by implication. */
    private static List<FromRef> publishedInputs(Step step) {
        if (!(step instanceof Step.Inline inline)) return List.of();
        if (inline.from() instanceof FromClause.Flow inputs) {
            if (inline.body() instanceof TransformBody.Union || inline.body() instanceof TransformBody.Js
                    || inline.body() instanceof TransformBody.Filter
                    || inline.body() instanceof TransformBody.MapProjection
                    || inline.body() instanceof TransformBody.Unwind && inputs.refs().size() == 1) return inputs.refs();
            return List.of();
        }
        if (!(inline.from() instanceof FromClause.Aliases inputs)) return List.of();
        String alias;
        if (inline.body() instanceof TransformBody.Nest nest && nest.root() != null) {
            alias = nest.root().from();
        } else if (inline.body() instanceof TransformBody.Join join) {
            try {
                alias = SqlFrontEnd.factSource(join.sql()).declared();
            } catch (SqlFrontEndException unresolved) {
                return List.of();
            }
        } else return List.of();
        var published = inputs.aliases().get(alias);
        return published == null ? List.of() : List.of(published);
    }

    // Older published syncs can explicitly route several tables to a single keyed or keyless writer.
    // Never extend that exception to a newly introduced replacement rule or a generated destination.
    public static boolean explicitSharedTable(SyncElement sync, String table, String first, String next) {
        var rule = sync.rename();
        return rule != null && rule.replace() == null && rule.map() != null
                && table.equals(rule.map().get(first)) && table.equals(rule.map().get(next));
    }

    private static void checkPipeline(PipelineResource pipeline, Map<String, Resource> byId) {
        List<SyncElement> sync = switch (pipeline.serve()) {
            case null -> null;
            case ServeBlock.Inline inline -> inline.sync();
            case ServeBlock.Use use -> byId.get(use.use()) instanceof ServeResource definition ? definition.sync() : null;
        };
        if (sync == null || sync.isEmpty()) return;
        var steps = steps(pipeline, byId);
        var declared = declaredTables(pipeline, byId);
        var selected = selectedTables(pipeline, declared, steps, byId);
        boolean union = selectedUnion(pipeline, steps) != null;
        var physical = new LinkedHashSet<String>();
        declared.forEach(input -> physical.add(input.table()));
        selected.forEach(input -> { if (input.physical() != null) physical.add(input.physical()); });
        PipelinePhysicalTables.forEachExplicitTable(pipeline, physical::add);
        // A Union also reserves its landing against other declared tables.
        var tables = new LinkedHashSet<>(selected);
        if (union) declared.forEach(input -> {
            if (selected.stream().noneMatch(output -> java.util.Objects.equals(output.source(), input.source())
                    && input.table().equals(output.physical())))
                tables.add(new PublishedTable(input.source(), input.table(), null, input.table()));
        });
        Map<String, Map<String, String>> claimed = new LinkedHashMap<>();
        var uncertain = new java.util.ArrayList<UncertainClaim>();
        for (int i = 0; i < sync.size(); i++) {
            SyncElement element = sync.get(i);
            checkBlankMapEntries(element.rename(), "serve.sync[" + i + "].rename.map");
            var first = new LinkedHashMap<String, String>();
            var firstStream = new LinkedHashMap<String, PublishedTable>();
            for (var input : tables) {
                if (input.source() == null && pipeline.sourceBindings().stream().anyMatch(binding ->
                        !TableRename.mappingKey(input.table(), binding, element.rename(), physical).equals(input.table())))
                    continue; // Only discovery can decide if this binding-specific exception applies.
                String key = TableRename.mappingKey(input.table(), input.source(), element.rename(), physical);
                String target = TableRename.apply(key, element.rename(),
                        input.physical() != null && !input.table().equals(input.physical()));
                if (!key.equals(input.table()) && !java.util.Objects.equals(target, TableRename.apply(input.table(), element.rename()))
                        && possiblePhysicalReservation(key, pipeline, byId)) {
                    uncertain.add(new UncertainClaim(input, element, i, key, target,
                            TableRename.apply(input.table(), element.rename()), first, firstStream));
                    continue;
                }

                if (input.qualificationUnknown()) {
                    String qualified = TableRename.destination(input.source() + "." + input.physical(),
                            input.source(), element.rename(), physical, true);
                    if (!java.util.Objects.equals(target, qualified)) continue;
                }
                String previous = first.putIfAbsent(target, key);
                var previousStream = firstStream.putIfAbsent(target, input);
                // Forwarded routes can share one arriving stream. Schema-aware planning
                // still requires their target keys and physical landing to agree.
                if (previousStream != null && input.sameStream(previousStream)) continue;
                if (previous != null && (union ? selected.contains(input)
                        : explicitSharedTable(element, target, previous, key)
                                || !TableRename.active(element.rename()) && previous.equals(key))) continue;
                claim(target, input.table(), element, i, claimed);
            }
        }
        for (var candidate : uncertain) {
            String owner = candidate.element().id() == null ? String.valueOf(candidate.index()) : candidate.element().id();
            String[] targets = {candidate.target(), candidate.alternative()};
            String[] keys = {candidate.key(), candidate.input().table()};
            boolean allBlocked = true;
            for (int option = 0; option < targets.length; option++) {
                String target = targets[option];
                if (target == null || target.isBlank()) continue;
                String previousOwner = claimed.getOrDefault(candidate.element().source(), Map.of()).get(target);
                if (previousOwner == null) { allBlocked = false; break; }
                if (!owner.equals(previousOwner)) continue;
                var previous = candidate.streams().get(target);
                if (previous != null && candidate.input().sameStream(previous)
                        || (union ? selected.contains(candidate.input())
                                : explicitSharedTable(candidate.element(), target, candidate.first().get(target), keys[option]))) {
                    allBlocked = false;
                    break;
                }
            }
            if (allBlocked) claim(candidate.target(), candidate.input().table(), candidate.element(), candidate.index(), claimed);
        }
    }

    private record UncertainClaim(PublishedTable input, SyncElement element, int index, String key, String target,
            String alternative, Map<String, String> first, Map<String, PublishedTable> streams) {}

    private static boolean possiblePhysicalReservation(String name, PipelineResource pipeline, Map<String, Resource> byId) {
        var candidates = new LinkedHashMap<String, Set<String>>();
        for (var reference : pipeline.sources()) {
            if (!(byId.get(reference.id()) instanceof SourceResource source)) continue;
            if (source.tables() == null || source.tables().isEmpty()
                    || source.tables().stream().anyMatch(selector -> maySelect(selector, name)))
                candidates.put(reference.binding(), Set.of(name));
        }
        if (candidates.isEmpty()) return false;
        return PipelinePhysicalTables.selectedTables(pipeline, candidates).entrySet().stream()
                .anyMatch(entry -> candidates.containsKey(entry.getKey()) && entry.getValue().contains(name));
    }

    private static String aggregateOwner(Step step, Set<String> bindings, Set<Upstream> declared,
            Map<String, Step> steps, Map<String, List<TableRef>> selectors) {
        Set<String> seen = new LinkedHashSet<>();
        while (step != null && seen.add(step.id()) && step.from() instanceof FromClause.Flow flow
                && flow.refs().size() == 1) {
            var inputs = new LinkedHashSet<Upstream>();
            if (flow.refs().getFirst() instanceof FromRef.Regex regex) {
                var matchedSteps = new java.util.ArrayDeque<FromRef>();
                selectMatching(regex.pattern(), declared, inputs, steps.keySet(), matchedSteps);
                if (!matchedSteps.isEmpty()) return null;
            } else {
                String name = ((FromRef.Literal) flow.refs().getFirst()).ref();
                step = steps.get(name);
                if (step != null) continue;
                selectLiteral(name, bindings, declared, inputs, selectors);
            }
            return inputs.size() == 1 ? inputs.getFirst().source() : null;
        }
        return null;
    }

    private record PublishedTable(String source, String table, String assembly, String physical,
            boolean qualificationUnknown) {
        PublishedTable(String source, String table, String assembly, String physical) {
            this(source, table, assembly, physical, false);
        }
        boolean sameStream(PublishedTable other) {
            if (assembly != null) return assembly.equals(other.assembly());
            return other.assembly() == null && source != null && source.equals(other.source())
                    && physical != null && physical.equals(other.physical());
        }
    }

    /** Assembly stream identity survives even when its output keeps the fact's physical name. */
    private static Set<PublishedTable> selectedTables(PipelineResource pipeline, Set<Upstream> declared, Map<String, Step> steps,
            Map<String, Resource> byId) {
        var selected = new LinkedHashSet<PublishedTable>();
        if (!(serveInputs(pipeline) instanceof FromClause.Flow flow)) {
            declared.forEach(input -> selected.add(new PublishedTable(input.source(), input.table(), null, input.table())));
            return selected;
        }
        var pending = new java.util.ArrayDeque<>(flow.refs());
        var visited = new LinkedHashSet<FromRef>();
        var bindings = new LinkedHashSet<>(pipeline.sourceBindings());
        var selectors = new LinkedHashMap<String, List<TableRef>>();
        for (var ref : pipeline.sources()) {
            if (byId.get(ref.id()) instanceof SourceResource source && source.tables() != null)
                selectors.put(ref.binding(), source.tables());
        }
        var declarations = new LinkedHashMap<String, Set<String>>();
        declared.forEach(input -> declarations.computeIfAbsent(input.source(), ignored -> new LinkedHashSet<>()).add(input.table()));
        var selectedByBinding = PipelinePhysicalTables.selectedTables(pipeline, declarations);
        while (!pending.isEmpty()) {
            var ref = pending.removeFirst();
            if (!visited.add(ref)) continue;
            if (ref instanceof FromRef.Regex regex) {
                var physical = new LinkedHashSet<Upstream>();
                selectMatching(regex.pattern(), declared, physical, steps.keySet(), pending);
                physical.forEach(input -> selected.add(new PublishedTable(input.source(), input.table(), null, input.table())));
            } else {
                String name = ((FromRef.Literal) ref).ref();
                FromRef view = viewInput(pipeline, name);
                var step = steps.get(name);
                if (view != null) pending.add(view);
                else if (step instanceof Step.Inline inline && inline.body() instanceof TransformBody.Aggregate) {
                    selected.add(new PublishedTable(aggregateOwner(step, bindings, declared, steps, selectors), name, name, null));
                } else if (step instanceof Step.Inline inline && inline.body() instanceof TransformBody.Nest nest) {
                    String assembly = nest.root().embed() == null || nest.root().embed().isEmpty() ? null : step.id();
                    for (var root : publishedInputs(inline)) {
                        FromRef published = nestRootTable(root, steps);
                        if (published instanceof FromRef.Literal literal && steps.containsKey(literal.ref())) {
                            selected.add(new PublishedTable(aggregateOwner(steps.get(literal.ref()), bindings, declared, steps, selectors),
                                    literal.ref(), assembly == null ? literal.ref() : assembly, null));
                        } else if (published instanceof FromRef.Literal literal) {
                            var physical = new LinkedHashSet<Upstream>();
                            selectLiteral(literal.ref(), bindings, declared, physical, selectors);
                            physical.forEach(input -> selected.add(new PublishedTable(input.source(), input.table(), assembly, input.table())));
                        }
                    }
                } else if (step instanceof Step.Inline inline && inline.body() instanceof TransformBody.Join) {
                    for (var fact : publishedInputs(inline)) {
                        if (fact instanceof FromRef.Literal literal) {
                            var physical = new LinkedHashSet<Upstream>();
                            selectLiteral(literal.ref(), bindings, declared, physical, selectors);
                            boolean qualified = TableRename.qualifiedFact(fact, bindings, selectedByBinding);
                            physical.forEach(input -> selected.add(new PublishedTable(input.source(),
                                    qualified ? literal.ref() : input.table(), step.id(), input.table(),
                                    !qualified && qualificationUnknown(pipeline, input, bindings, selectors))));
                        }
                    }
                } else if (step != null) pending.addAll(publishedInputs(step));
                else {
                    var physical = new LinkedHashSet<Upstream>();
                    selectLiteral(name, bindings, declared, physical, selectors);
                    physical.forEach(input -> selected.add(new PublishedTable(input.source(), input.table(), null, input.table())));
                }
            }
        }
        return selected;
    }

    /** Discovery can still qualify a fact when another selected source uses dynamic table selectors. */
    private static boolean qualificationUnknown(PipelineResource pipeline, Upstream fact, Set<String> bindings,
            Map<String, List<TableRef>> selectors) {
        if (fact.source() == null) return false;
        for (String binding : bindings) {
            if (binding.equals(fact.source())) continue;
            var declared = selectors.get(binding);
            if (declared != null && !declared.isEmpty()
                    && declared.stream().noneMatch(selector -> maySelect(selector, fact.table()))) continue;
            var possible = PipelinePhysicalTables.selectedTables(pipeline, Map.of(binding, Set.of(fact.table())));
            if (possible.getOrDefault(binding, Set.of()).contains(fact.table())) return true;
        }
        return false;
    }

    private static FromRef nestRootTable(FromRef root, Map<String, Step> steps) {
        FromRef current = root;
        var seen = new LinkedHashSet<String>();
        while (current instanceof FromRef.Literal literal) {
            Step step = steps.get(literal.ref());
            if (step == null) return current;
            if (!seen.add(literal.ref()) || !(step instanceof Step.Inline inline)
                    || !(inline.body() instanceof TransformBody.MapProjection || inline.body() instanceof TransformBody.Filter)
                    || !(inline.from() instanceof FromClause.Flow flow) || flow.refs().size() != 1) return root;
            current = flow.refs().getFirst();
        }
        return root;
    }

    private static void selectLiteral(String name, Set<String> bindings, Set<Upstream> declared, Set<Upstream> selected,
            Map<String, List<TableRef>> selectors) {
        int dot = name.indexOf('.');
        if (dot > 0 && bindings.contains(name.substring(0, dot))) {
            selected.add(new Upstream(name.substring(0, dot), name.substring(dot + 1)));
        } else if (bindings.contains(name)) {
            declared.stream().filter(input -> name.equals(input.source())).forEach(selected::add);
        } else {
            var matches = declared.stream().filter(input -> name.equals(input.table())).toList();
            if (!matches.isEmpty()) selected.addAll(matches);
            else {
                var candidates = bindings.stream().filter(binding -> !selectors.containsKey(binding)
                        || selectors.get(binding).stream().anyMatch(selector -> maySelect(selector, name))).toList();
                selected.add(new Upstream(candidates.size() == 1 ? candidates.getFirst() : null, name));
            }
        }
    }

    private static boolean maySelect(TableRef selector, String name) {
        if (!(selector instanceof TableRef.Regex regex)) return false;
        try {
            return name.matches(regex.pattern());
        } catch (java.util.regex.PatternSyntaxException invalid) {
            return true; // Leave malformed selectors to their own diagnostic.
        }
    }

    private static void selectMatching(String expression, Set<Upstream> declared, Set<Upstream> selected,
            Set<String> steps, Collection<FromRef> pending) {
        java.util.regex.Pattern pattern;
        try {
            pattern = java.util.regex.Pattern.compile(expression);
        } catch (java.util.regex.PatternSyntaxException invalid) {
            return; // Leave malformed selectors to the selector diagnostic.
        }
        for (var input : declared) {
            if (pattern.matcher(input.table()).matches() || pattern.matcher(input.source()).matches()
                    || pattern.matcher(input.source() + "." + input.table()).matches()) selected.add(input);
        }
        for (var step : steps) {
            if (pattern.matcher(step).matches()) pending.add(FromRef.literal(step));
        }
    }

    /** A map entry is literal, so a blank target name in one is wrong whatever the source declares. */
    private static void checkBlankMapEntries(RenameSpec rename, String path) {
        if (rename == null || rename.map() == null) {
            return;
        }
        for (Map.Entry<String, String> entry : rename.map().entrySet()) {
            if (entry.getValue() == null || entry.getValue().isBlank()) {
                throw illegalValue(path, entry.getKey() + ": " + entry.getValue());
            }
        }
    }

    /** Records one element's target name for one source table, refusing a blank name or a second claim. */
    private static void claim(String target, String table, SyncElement element, int index,
            Map<String, Map<String, String>> claimed) {
        String path = "serve.sync[" + index + "]" + (element.rename() == null ? "" : ".rename");
        if (target == null || target.isBlank()) {
            throw illegalValue(path, table);
        }
        String owner = element.id() != null ? element.id() : String.valueOf(index);
        String previous = claimed.computeIfAbsent(element.source(), k -> new LinkedHashMap<>())
                .putIfAbsent(target, owner);
        if (previous != null) {
            throw new DslException(DslError.COMPOSITION, path, 0, 0, null, Map.of("detail",
                    "sync '" + owner + "' writes target table '" + target + "' to '" + element.source()
                            + "', which sync '" + previous + "' already writes"));
        }
    }

    private static DslException illegalValue(String path, String value) {
        return new DslException(DslError.ILLEGAL_VALUE, path, 0, 0, null,
                Map.of("value", value, "expected", "a non-blank target table name"));
    }

    /** Resolve literal declarations per binding. Defer unknown names to discovery. */
    private static Set<Upstream> declaredTables(PipelineResource pipeline, Map<String, Resource> byId) {
        var tables = new LinkedHashSet<Upstream>();
        for (var ref : pipeline.sources()) {
            if (!(byId.get(ref.id()) instanceof SourceResource source) || source.tables() == null) continue;
            for (TableRef table : source.tables()) {
                if (table instanceof TableRef.Literal literal) tables.add(new Upstream(ref.binding(), literal.name()));
                else if (table instanceof TableRef.Spec spec) tables.add(new Upstream(ref.binding(), spec.name()));
            }
        }
        return tables;
    }
}
