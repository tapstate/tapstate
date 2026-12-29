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
        for (int i = 0; i < pipeline.transforms().size(); i++) {
            Step step = pipeline.transforms().get(i);
            if (step instanceof Step.Use use && byId.get(use.use()) instanceof TransformResource definition) {
                boolean aliases = definition.body() instanceof TransformBody.Nest || definition.body() instanceof TransformBody.Join;
                if (aliases != (use.from() instanceof FromClause.Aliases)) {
                    throw new DslException(DslError.COMPOSITION, "transforms[" + i + "].from", 0, 0, null,
                            Map.of("detail", "reusable transform input form does not match its body"));
                }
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
    public static boolean explicitSharedTable(SyncElement sync, boolean firstMapped, boolean nextMapped) {
        return firstMapped && nextMapped && sync.rename() != null && sync.rename().replace() == null;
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
        // The legacy workspace deferred plain writer checks for the entire open selection,
        // including literals next to regex selectors. Still reserve their destinations.
        boolean openSelection = pipeline.sources().stream().anyMatch(ref ->
                byId.get(ref.id()) instanceof SourceResource source && (source.tables() == null
                        || source.tables().isEmpty() || source.tables().stream().anyMatch(TableRef.Regex.class::isInstance)));
        var selection = selectedTables(pipeline, declared, steps, byId);
        var selected = selection.published();
        boolean union = selectedUnion(pipeline, steps) != null;
        var physical = new LinkedHashSet<String>();
        declared.forEach(input -> physical.add(input.table()));
        selected.forEach(input -> { if (input.physical() != null) physical.add(input.physical()); });
        PipelinePhysicalTables.forEachExplicitTable(pipeline, physical::add);
        // A Union reserves distinct declared names and duplicate names read by another route.
        var tables = new LinkedHashSet<>(selected);
        if (union) {
            var routed = selection.routed();
            var reservations = new LinkedHashSet<>(declared);
            routed.forEach((binding, names) -> names.forEach(name -> reservations.add(new Upstream(binding, name))));
            reservations.forEach(input -> {
                boolean selectedName = selected.stream().anyMatch(output -> input.table().equals(output.physical()));
                boolean selectedOwner = selected.stream().anyMatch(output -> input.table().equals(output.physical())
                        && java.util.Objects.equals(input.source(), output.source()));
                if (!selectedOwner && (!selectedName || routed.getOrDefault(input.source(), Set.of()).contains(input.table())))
                    tables.add(new PublishedTable(input.source(), input.table(), null, input.table()));
            });
        }
        var selectedClaims = new LinkedHashSet<>(selected);
        var claimed = new LinkedHashMap<Destination, Claim>();
        var uncertain = new LinkedHashMap<Decision, Map<String, List<Outcomes>>>();
        var inputs = new java.util.ArrayList<InputChoice>();
        for (var input : tables) {
            var bindings = new LinkedHashMap<String, Set<PublishedTable>>();
            possibleOwners(input, pipeline, byId).forEach(binding -> bindings.put(binding, Set.of(input)));
            inputs.add(new InputChoice(new Decision(input.source(), input.table()), bindings, false));
        }
        selection.required().forEach((name, alternatives) -> {
            var decision = new Decision(null, name);
            inputs.add(new InputChoice(decision, alternatives, true));
            var choices = uncertain.computeIfAbsent(decision, ignored -> new LinkedHashMap<>());
            alternatives.keySet().forEach(binding -> choices.put(binding, new java.util.ArrayList<>()));
            alternatives.values().forEach(outputs -> {
                selectedClaims.addAll(outputs);
                outputs.forEach(input -> { if (input.physical() != null) physical.add(input.physical()); });
            });
        });
        for (int i = 0; i < sync.size(); i++) {
            SyncElement element = sync.get(i);
            var rule = element.rename();
            checkBlankMapEntries(rule, "serve.sync[" + i + "].rename.map");
            for (var choice : inputs) {
                for (var owner : choice.owners().entrySet()) {
                    String binding = owner.getKey();
                    for (var input : owner.getValue()) {
                        boolean dynamic = openSelection || binding != null && input.physical() != null
                                && !declared.contains(new Upstream(binding, input.physical()));
                        String key = TableRename.mappingKey(input.table(), binding, rule, physical);
                        boolean generated = input.physical() != null && !input.table().equals(input.physical())
                                && !input.table().equals(input.source());
                        var normal = new Claim(input, element, i, key, generated, dynamic);
                        var reserved = !key.equals(input.table()) && possiblePhysicalReservation(key, pipeline, byId)
                                ? new Claim(input, element, i, input.table(), generated, dynamic) : normal;
                        var qualified = normal;
                        if (input.qualification() == Qualification.DYNAMIC) {
                            String name = binding + "." + input.physical();
                            qualified = new Claim(input, element, i, TableRename.mappingKey(name, binding, rule, physical), true, dynamic);
                        }
                        // Even an invariant name can lose the right to share if it becomes generated.
                        // Never let a provisional claim mask the other writers of that destination.
                        if (!choice.required() && choice.owners().size() == 1 && normal.equals(reserved) && normal.equals(qualified)) {
                            checkClaim(normal, claimed.putIfAbsent(normal.destination(), normal), union, selectedClaims);
                        } else {
                            uncertain.computeIfAbsent(choice.decision(), ignored -> new LinkedHashMap<>())
                                    .computeIfAbsent(binding, ignored -> new java.util.ArrayList<>())
                                    .add(new Outcomes(normal, reserved, qualified));
                        }
                    }
                }
            }
        }
        // All syncs see one discovery snapshot. Choose a consistent outcome across inputs too:
        // a destination free for each input in isolation may be needed by two of them.
        checkAssignments(uncertain.values(), claimed, union, selectedClaims);
    }

    private static List<String> possibleOwners(PublishedTable input, PipelineResource pipeline,
            Map<String, Resource> byId) {
        if (!input.possibleBindings().isEmpty()) {
            var choices = new java.util.ArrayList<>(input.possibleBindings());
            choices.add(null);
            return choices;
        }
        if (input.source() != null) return List.of(input.source());
        if (input.qualification() == Qualification.UNOWNED) return java.util.Collections.singletonList(null);
        var bindings = new java.util.ArrayList<String>();
        for (var reference : pipeline.sources()) {
            if (input.physical() == null || !(byId.get(reference.id()) instanceof SourceResource source)
                    || source.tables() == null || source.tables().isEmpty()
                    || source.tables().stream().anyMatch(selector -> maySelect(selector, input.physical())))
                bindings.add(reference.binding());
        }
        // An assembly without an identifiable owner can also publish its own unqualified name.
        if (input.physical() == null || bindings.isEmpty()) bindings.add(null);
        return bindings;
    }

    // Direct and assembled outputs of one fact share its discovery reservation,
    // while their Claims retain separate writer identities.
    private record Decision(String source, String table) {}
    private record InputChoice(Decision decision, Map<String, Set<PublishedTable>> owners, boolean required) {}
    private record Outcomes(Claim normal, Claim reserved, Claim qualified) {}

    private static final class Choice {
        final List<List<Claim>> alternatives;
        final Set<Integer> conflicts = new LinkedHashSet<>();
        final List<Destination> inserted = new java.util.ArrayList<>();
        int next;

        Choice(Map<String, List<Outcomes>> owners) {
            alternatives = new java.util.ArrayList<>(3);
            for (var group : owners.values()) {
                add(group.stream().map(Outcomes::normal).toList());
                add(group.stream().map(Outcomes::reserved).toList());
                add(group.stream().map(Outcomes::qualified).toList());
            }
        }

        private void add(List<Claim> candidate) {
            if (!alternatives.contains(candidate)) alternatives.add(candidate);
        }

        void undo(Map<Destination, Claim> claimed, Map<Destination, Integer> owners) {
            for (var destination : inserted) {
                claimed.remove(destination);
                owners.remove(destination);
            }
            inserted.clear();
        }
    }

    // Iterate instead of recursing once per selected table. On failure revisit only a decision
    // that actually blocked a candidate, skipping independent selections between the two.
    private static void checkAssignments(Collection<Map<String, List<Outcomes>>> groups, Map<Destination, Claim> claimed,
            boolean union, Set<PublishedTable> selected) {
        var choices = groups.stream().map(Choice::new).toList();
        var owners = new LinkedHashMap<Destination, Integer>();
        int index = 0;
        Claim rejected = null;
        Claim blocker = null;
        search: while (index < choices.size()) {
            var choice = choices.get(index);
            if (choice.next < choice.alternatives.size()) {
                for (var claim : choice.alternatives.get(choice.next++)) {
                    var destination = claim.destination();
                    var previous = claimed.get(destination);
                    if (!claim.available(previous, union, selected)) {
                        rejected = claim;
                        blocker = previous;
                        Integer owner = owners.get(destination);
                        if (owner != null && owner != index) choice.conflicts.add(owner);
                        choice.undo(claimed, owners);
                        continue search;
                    }
                    if (previous == null) {
                        claimed.put(destination, claim);
                        owners.put(destination, index);
                        choice.inserted.add(destination);
                    }
                }
                index++;
                continue;
            }
            if (choice.conflicts.isEmpty()) {
                checkClaim(rejected, blocker, union, selected);
                return;
            }
            int retry = java.util.Collections.max(choice.conflicts);
            choice.conflicts.remove(retry);
            choices.get(retry).conflicts.addAll(choice.conflicts);
            while (index > retry) {
                var skipped = choices.get(index--);
                skipped.undo(claimed, owners);
                skipped.next = 0;
                skipped.conflicts.clear();
            }
            choices.get(retry).undo(claimed, owners);
        }
    }

    private record Destination(String connection, String table) {}

    private record Claim(PublishedTable input, SyncElement sync, int index, String key,
            Destination destination, boolean explicit, boolean dynamic) {
        Claim(PublishedTable input, SyncElement sync, int index, String key, boolean generated, boolean dynamic) {
            this(input, sync, index, key,
                    new Destination(sync.source(), TableRename.apply(key, sync.rename(), generated)),
                    TableRename.usesMapping(key, sync.rename(), generated), dynamic);
        }

        String owner() { return sync.id() == null ? String.valueOf(index) : sync.id(); }

        boolean available(Claim previous, boolean union, Set<PublishedTable> selected) {
            if (destination.table() == null || destination.table().isBlank()) return false;
            if (previous == null) return true;
            if (previous.index() != index) return dynamic && previous.dynamic()
                    && previous.key().equals(key)
                    && !TableRename.active(sync.rename()) && !TableRename.active(previous.sync().rename());
            if (input.sameStream(previous.input())) return true;
            if (!TableRename.active(sync.rename()) && previous.key().equals(key)) return true;
            if (union) return selected.contains(input) && selected.contains(previous.input());
            return explicitSharedTable(sync, previous.explicit(), explicit);
        }
    }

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

    private static PublishedTable assemblyOutput(String name, String assembly, Step step, Set<String> bindings,
            Set<Upstream> declared, Map<String, Step> steps, Map<String, List<TableRef>> selectors) {
        var unresolved = new PublishedTable(null, name, assembly, null);
        Set<String> seen = new LinkedHashSet<>();
        var pending = new java.util.ArrayDeque<FromRef>();
        if (step.from() instanceof FromClause.Flow flow) pending.addAll(flow.refs());
        else pending.addAll(publishedInputs(step));
        var inputs = new LinkedHashSet<Upstream>();
        Set<String> open = new LinkedHashSet<>();
        while (!pending.isEmpty()) {
            var ref = pending.removeFirst();
            if (ref instanceof FromRef.Regex regex) {
                bindings.stream().filter(binding -> openBinding(binding, selectors)
                        && reachable(regex.pattern(), binding, selectors.get(binding), declared)).forEach(open::add);
                selectMatching(regex.pattern(), declared, inputs, steps.keySet(), pending);
                continue;
            }
            String token = ((FromRef.Literal) ref).ref();
            Step branch = steps.get(token);
            if (branch == null) {
                if (bindings.contains(token) && openBinding(token, selectors)) open.add(token);
                selectLiteral(token, bindings, declared, inputs, selectors);
            } else if (seen.add(token)) {
                var upstream = publishedInputs(branch);
                if (upstream.isEmpty()) return unresolved;
                pending.addAll(upstream);
            }
        }
        // Ownership follows distinct arriving streams, including branches behind maps and filters.
        if (inputs.size() > 1 && inputs.stream().allMatch(input -> input.source() != null))
            return new PublishedTable(null, name, assembly, null, Qualification.UNOWNED);
        if (inputs.size() == 1 && inputs.getFirst().source() != null)
            return new PublishedTable(inputs.getFirst().source(), name, assembly, null, Qualification.DEFAULT,
                    open.isEmpty() ? Set.of() : Set.of(inputs.getFirst().source()));
        if (inputs.isEmpty() && !open.isEmpty())
            return new PublishedTable(null, name, assembly, null, Qualification.DEFAULT, Set.copyOf(open));
        return unresolved;
    }

    // For exact selectors we can rule out disjoint dynamic tables without discovery.
    private static boolean reachable(String expression, String binding, List<TableRef> selectors, Set<Upstream> established) {
        if (selectors == null || selectors.isEmpty()) return true;
        String body = expression.startsWith("^") ? expression.substring(1) : expression;
        String token = body.endsWith("$") ? body.substring(0, body.length() - 1) : body;
        if (token.equals(binding)) return true;
        if (token.matches("[A-Za-z0-9_-]+"))
            return !established.contains(new Upstream(binding, token))
                    && selectors.stream().anyMatch(selector -> maySelect(selector, token));
        return true;
    }

    private static boolean openBinding(String binding, Map<String, List<TableRef>> selectors) {
        var tables = selectors.get(binding);
        return tables == null || tables.isEmpty() || tables.stream().anyMatch(TableRef.Regex.class::isInstance);
    }

    private enum Qualification { DEFAULT, DYNAMIC, UNOWNED }

    private record PublishedTable(String source, String table, String assembly, String physical,
            Qualification qualification, Set<String> possibleBindings) {
        PublishedTable(String source, String table, String assembly, String physical, Qualification qualification) {
            this(source, table, assembly, physical, qualification, Set.of());
        }
        PublishedTable(String source, String table, String assembly, String physical) {
            this(source, table, assembly, physical, Qualification.DEFAULT);
        }
        boolean sameStream(PublishedTable other) {
            if (assembly != null) return assembly.equals(other.assembly());
            return other.assembly() == null && source != null && source.equals(other.source())
                    && physical != null && physical.equals(other.physical());
        }
    }

    private record TableSelection(Set<PublishedTable> published, Map<String, Set<String>> routed,
            Map<String, Map<String, Set<PublishedTable>>> required) {}

    /** Assembly stream identity survives even when its output keeps the fact's physical name. */
    private static TableSelection selectedTables(PipelineResource pipeline, Set<Upstream> declared, Map<String, Step> steps,
            Map<String, Resource> byId) {
        return selectedTables(pipeline, declared, steps, byId, true);
    }

    private static TableSelection selectedTables(PipelineResource pipeline, Set<Upstream> declared, Map<String, Step> steps,
            Map<String, Resource> byId, boolean requirements) {
        var selected = new LinkedHashSet<PublishedTable>();
        if (!(serveInputs(pipeline) instanceof FromClause.Flow flow)) {
            declared.forEach(input -> selected.add(new PublishedTable(input.source(), input.table(), null, input.table())));
            return new TableSelection(selected, Map.of(), Map.of());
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
        var ambiguous = new LinkedHashMap<String, List<String>>();
        var clauses = new java.util.ArrayList<FromClause>();
        steps.values().forEach(step -> clauses.add(step.from()));
        if (pipeline.view() instanceof ViewBlock.Inline view) clauses.add(FromClause.list(view.from()));
        if (pipeline.view() instanceof ViewBlock.Use view) clauses.add(FromClause.list(view.from()));
        clauses.add(serveInputs(pipeline));
        for (var clause : clauses) {
            var refs = clause instanceof FromClause.Flow inputs ? inputs.refs()
                    : ((FromClause.Aliases) clause).aliases().values();
            for (var ref : refs) {
                if (!(ref instanceof FromRef.Literal literal)) continue;
                String name = literal.ref();
                int dot = name.indexOf('.');
                if (bindings.contains(name) || steps.containsKey(name) || viewInput(pipeline, name) != null
                        || dot > 0 && bindings.contains(name.substring(0, dot))) continue;
                var candidates = bindings.stream().filter(binding ->
                        declarations.getOrDefault(binding, Set.of()).contains(name)
                                || !selectors.containsKey(binding) || selectors.get(binding).isEmpty()
                                || selectors.get(binding).stream().anyMatch(selector -> maySelect(selector, name))).toList();
                if (candidates.size() == 1)
                    declarations.computeIfAbsent(candidates.getFirst(), ignored -> new LinkedHashSet<>()).add(name);
                else if (requirements && candidates.size() > 1
                        && declared.stream().noneMatch(input -> input.table().equals(name)))
                    ambiguous.put(name, candidates);
            }
        }
        var selectedByBinding = PipelinePhysicalTables.selectedTables(pipeline, declarations);
        // Explicit routes establish physical inputs even when Source declarations are dynamic.
        var established = new LinkedHashSet<>(declared);
        selectedByBinding.forEach((binding, tables) -> tables.forEach(table -> established.add(new Upstream(binding, table))));
        while (!pending.isEmpty()) {
            var ref = pending.removeFirst();
            if (!visited.add(ref)) continue;
            if (ref instanceof FromRef.Regex regex) {
                var physical = new LinkedHashSet<Upstream>();
                selectMatching(regex.pattern(), established, physical, steps.keySet(), pending);
                physical.forEach(input -> selected.add(new PublishedTable(input.source(), input.table(), null, input.table())));
            } else {
                String name = ((FromRef.Literal) ref).ref();
                FromRef view = viewInput(pipeline, name);
                var step = steps.get(name);
                if (view != null) pending.add(view);
                else if (step instanceof Step.Inline inline && inline.body() instanceof TransformBody.Aggregate) {
                    selected.add(assemblyOutput(name, name, step, bindings, established, steps, selectors));
                } else if (step instanceof Step.Inline inline && inline.body() instanceof TransformBody.Nest nest) {
                    String assembly = nest.root().embed() == null || nest.root().embed().isEmpty() ? null : step.id();
                    for (var root : publishedInputs(inline)) {
                        FromRef published = nestRootTable(root, steps);
                        if (published instanceof FromRef.Literal literal && steps.containsKey(literal.ref())) {
                            selected.add(assemblyOutput(literal.ref(), assembly == null ? literal.ref() : assembly,
                                    steps.get(literal.ref()), bindings, established, steps, selectors));
                        } else if (published instanceof FromRef.Literal literal) {
                            var physical = new LinkedHashSet<Upstream>();
                            selectLiteral(literal.ref(), bindings, established, physical, selectors);
                            // Only a direct Nest binding keeps the binding as its authored landing.
                            // A Filter or Map in between already lands on the physical table.
                            boolean direct = root.equals(published) && bindings.contains(literal.ref());
                            if (direct && physical.isEmpty())
                                selected.add(new PublishedTable(literal.ref(), literal.ref(), assembly, null));
                            physical.forEach(input -> selected.add(new PublishedTable(input.source(),
                                    direct ? literal.ref() : input.table(), assembly, input.table())));
                        }
                    }
                } else if (step instanceof Step.Inline inline && inline.body() instanceof TransformBody.Join) {
                    for (var fact : publishedInputs(inline)) {
                        if (fact instanceof FromRef.Literal literal) {
                            var physical = new LinkedHashSet<Upstream>();
                            selectLiteral(literal.ref(), bindings, established, physical, selectors);
                            boolean qualified = TableRename.qualifiedFact(fact, bindings, selectedByBinding);
                            physical.forEach(input -> selected.add(new PublishedTable(input.source(),
                                    qualified ? literal.ref() : input.table(), step.id(), input.table(),
                                    !qualified && qualificationUnknown(pipeline, input, bindings, selectors)
                                            ? Qualification.DYNAMIC : Qualification.DEFAULT)));
                        }
                    }
                } else if (step != null) pending.addAll(publishedInputs(step));
                else {
                    var physical = new LinkedHashSet<Upstream>();
                    selectLiteral(name, bindings, established, physical, selectors);
                    physical.forEach(input -> selected.add(new PublishedTable(input.source(), input.table(), null, input.table())));
                }
            }
        }
        var required = new LinkedHashMap<String, Map<String, Set<PublishedTable>>>();
        ambiguous.forEach((name, candidates) -> {
            var alternatives = new LinkedHashMap<String, Set<PublishedTable>>();
            for (String binding : candidates) {
                var assigned = new LinkedHashSet<>(declared);
                assigned.add(new Upstream(binding, name));
                var resolved = selectedTables(pipeline, assigned, steps, byId, false);
                var outputs = new LinkedHashSet<PublishedTable>();
                resolved.published().stream().filter(input -> binding.equals(input.source()) && name.equals(input.physical()))
                        .filter(input -> !selected.contains(input)).forEach(outputs::add);
                alternatives.put(binding, outputs);
            }
            required.put(name, alternatives);
        });
        // The owner's alternative replaces the unresolved bare publication, not its sibling streams.
        selected.removeIf(input -> input.source() == null && required.containsKey(input.physical()));
        return new TableSelection(selected, selectedByBinding, required);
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

    private static void checkClaim(Claim claim, Claim previous,
            boolean union, Set<PublishedTable> selected) {
        if (claim.available(previous, union, selected)) return;
        String path = "serve.sync[" + claim.index() + "]" + (claim.sync().rename() == null ? "" : ".rename");
        String target = claim.destination().table();
        if (target == null || target.isBlank()) throw illegalValue(path, claim.input().table());
        throw new DslException(DslError.COMPOSITION, path, 0, 0, null, Map.of("detail",
                "sync '" + claim.owner() + "' writes target table '" + target + "' to '" + claim.sync().source()
                        + "', which sync '" + previous.owner() + "' already writes"));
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
