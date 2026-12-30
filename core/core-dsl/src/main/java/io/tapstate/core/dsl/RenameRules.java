package io.tapstate.core.dsl;

import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.RenameSpec;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.ServeResource;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.SyncElement;
import io.tapstate.core.model.TableRef;
import io.tapstate.core.model.TableRename;
import io.tapstate.core.model.ViewBlock;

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
 *   <li>only explicit Union inputs in one sync may share a target name, and no two sync
 *       elements may claim one target name on one connection.</li>
 * </ul>
 *
 * <p>Both are judged over the tables the pipeline's sources <em>declare</em>. A source whose selector is
 * dynamic — a regex, or an omitted {@code tables} meaning every table — has no name set to judge, so only
 * the map entries, which are literal wherever they appear, are checked for it. That is the deliberate limit
 * of a static gate: the runtime universe is not knowable here, and a rule that guessed at it would reject
 * workspaces that are fine.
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
        return selectedUnion(pipeline, Map.of()) != null;
    }

    private static Step selectedUnion(PipelineResource pipeline, Map<String, Resource> sources) {
        if (!(pipeline.serve() instanceof ServeBlock.Inline serve)
                || !(serve.from() instanceof FromClause.Flow flow) || flow.refs().size() != 1
                || !(flow.refs().getFirst() instanceof FromRef.Literal selected) || pipeline.transforms() == null) return null;
        var steps = new LinkedHashMap<String, Step>();
        pipeline.transforms().forEach(step -> steps.put(step.id(), step));
        // Removing each visited step also stops a cyclic declaration.
        var name = selected.ref();
        Step step;
        while ((step = steps.remove(name)) != null) {
            var body = AggregateStepRules.bodyOf(step, sources);
            if (body instanceof TransformBody.Union) return step;
            if (!(body instanceof TransformBody.Filter || body instanceof TransformBody.MapProjection
                    || body instanceof TransformBody.Unwind) || !(step.from() instanceof FromClause.Flow inputs)
                    || inputs.refs().size() != 1 || !(inputs.refs().getFirst() instanceof FromRef.Literal ref)) return null;
            name = ref.ref();
        }
        return null;
    }

    /** Assemblies publish the root or fact table. Their dependencies never share its landing by implication. */
    private static List<FromRef> publishedInputs(Step step, TransformBody body) {
        if (step.from() instanceof FromClause.Flow inputs) {
            if (body instanceof TransformBody.Union || body instanceof TransformBody.Filter
                    || body instanceof TransformBody.MapProjection || body instanceof TransformBody.Js
                    || body instanceof TransformBody.Unwind && inputs.refs().size() == 1) return inputs.refs();
            return List.of();
        }
        if (!(step.from() instanceof FromClause.Aliases inputs)) return List.of();
        String alias;
        if (body instanceof TransformBody.Nest nest && nest.root() != null) {
            alias = nest.root().from();
        } else if (body instanceof TransformBody.Join join) {
            try {
                alias = SqlFrontEnd.factSource(join.sql()).declared();
            } catch (SqlFrontEndException unresolved) {
                return List.of();
            }
        } else return List.of();
        var published = inputs.aliases().get(alias);
        return published == null ? List.of() : List.of(published);
    }

    private static Set<String> publishedRefs(PipelineResource pipeline, FromClause from, Map<String, Resource> sources, boolean keepJoins) {
        if (!(from instanceof FromClause.Flow flow)) return Set.of();
        var steps = new LinkedHashMap<String, Step>();
        if (pipeline.transforms() != null) pipeline.transforms().forEach(step -> steps.put(step.id(), step));
        var pending = new java.util.ArrayDeque<>(flow.refs());
        var visited = new LinkedHashSet<String>();
        var selected = new LinkedHashSet<String>();
        while (!pending.isEmpty()) {
            if (!(pending.removeFirst() instanceof FromRef.Literal literal) || !visited.add(literal.ref())) continue;
            var name = literal.ref();
            var step = steps.get(name);
            var body = step == null ? null : AggregateStepRules.bodyOf(step, sources);
            if (body instanceof TransformBody.Aggregate || keepJoins && body instanceof TransformBody.Join) {
                selected.add(name);
            } else if (step != null) {
                pending.addAll(publishedInputs(step, body));
            } else if (pipeline.view() instanceof ViewBlock.Inline view && name.equals(view.id())) {
                pending.add(view.from());
            } else if (pipeline.view() instanceof ViewBlock.Use view && name.equals(view.id())) {
                pending.add(view.from());
            } else selected.add(name);
        }
        return selected;
    }

    /** A whole group must be unchanged or explicitly shared. One identity entry cannot bridge the two. */
    public static final class DestinationClaims {
        private boolean unchanged = true;
        private boolean explicit = true;
        private String physicalKey;

        public boolean add(SyncElement sync, String target, String table, String key, boolean closedPhysicalKey) {
            unchanged &= target.equals(table);
            var rule = sync.rename();
            explicit &= rule != null && rule.replace() == null && rule.map() != null && target.equals(rule.map().get(key));
            if (closedPhysicalKey) {
                if (physicalKey == null) physicalKey = key;
                explicit &= physicalKey.equals(key);
            }
            return unchanged || explicit;
        }
    }

    public static boolean renamesTables(SyncElement sync) {
        var rule = sync.rename();
        return rule != null && (rule.caseMode() != null || rule.replace() != null || (rule.map() != null && !rule.map().isEmpty())
                || (rule.prefix() != null && !rule.prefix().isEmpty())
                || (rule.suffix() != null && !rule.suffix().isEmpty()));
    }

    private static void checkPipeline(PipelineResource pipeline, Map<String, Resource> byId) {
        List<SyncElement> sync = switch (pipeline.serve()) {
            case null -> null;
            case ServeBlock.Inline inline -> inline.sync();
            case ServeBlock.Use use -> byId.get(use.use()) instanceof ServeResource definition ? definition.sync() : null;
        };
        if (sync == null || sync.isEmpty()) return;
        if (pipeline.view() != null || pipeline.transforms() != null && !pipeline.transforms().isEmpty()) {
            if (pipeline.serve() instanceof ServeBlock.Use use) {
                if (sync.stream().noneMatch(sink -> sink.rename() != null && sink.rename().replace() != null)) return;
                pipeline = new PipelineResource(pipeline.id(), pipeline.metadata(), pipeline.sources(), pipeline.transforms(),
                        pipeline.view(), new ServeBlock.Inline(use.id(), use.from(), sync, null, null),
                        pipeline.settings(), pipeline.experimental());
            }
            checkTransformed(pipeline, byId);
            return;
        }
        var declared = copyTables(pipeline, byId);
        var selected = new LinkedHashSet<Upstream>();
        var from = pipeline.serve() instanceof ServeBlock.Inline inline ? inline.from()
                : ((ServeBlock.Use) pipeline.serve()).from();
        var bindings = new LinkedHashSet<>(pipeline.sourceBindings());
        if (from instanceof FromClause.Flow flow) for (var ref : flow.refs()) {
            if (ref instanceof FromRef.Literal literal) selectLiteral(literal.ref(), bindings, declared, selected);
            else if (ref instanceof FromRef.Regex regex) selectMatching(regex.pattern(), declared, selected);
        } else selected.addAll(declared);
        boolean open = pipeline.sources().stream().anyMatch(ref -> byId.get(ref.id()) instanceof SourceResource source
                && (source.tables() == null || source.tables().isEmpty()
                || source.tables().stream().anyMatch(TableRef.Regex.class::isInstance)));
        var physical = new LinkedHashSet<String>();
        for (var input : selected) physical.add(input.table());
        Map<String, Map<String, String>> claimed = new LinkedHashMap<>();
        var plain = new LinkedHashSet<String>();
        for (int i = 0; i < sync.size(); i++) {
            SyncElement element = sync.get(i);
            checkBlankMapEntries(element.rename(), "serve.sync[" + i + "].rename.map");
            // Dynamic and reusable selections defer plain writer checks. Keep
            // the first claim so a renamed writer still cannot overlap it.
            boolean repeat = !renamesTables(element) && !plain.add(element.source());
            var groups = new LinkedHashMap<String, DestinationClaims>();
            for (var input : selected) {
                String key = TableRename.mappingKey(input.table(), input.source(), element.rename());
                String target = TableRename.apply(key, element.rename());
                boolean duplicate = groups.containsKey(target);
                var group = groups.computeIfAbsent(target, ignored -> new DestinationClaims());
                if (group.add(element, target, input.table(), key, !open && physical.contains(key)) && duplicate) continue;
                if (!repeat || (!open && pipeline.serve() instanceof ServeBlock.Inline)) claim(target, input.table(), element, i, claimed);
            }
        }
    }

    private static void selectLiteral(String name, Set<String> bindings, Set<Upstream> declared, Set<Upstream> selected) {
        int dot = name.indexOf('.');
        if (dot > 0 && bindings.contains(name.substring(0, dot))) {
            selected.add(new Upstream(name.substring(0, dot), name.substring(dot + 1)));
        } else if (bindings.contains(name)) {
            declared.stream().filter(input -> name.equals(input.source())).forEach(selected::add);
        } else {
            var matches = declared.stream().filter(input -> name.equals(input.table())).toList();
            if (matches.isEmpty() && bindings.size() == 1) selected.add(new Upstream(bindings.iterator().next(), name));
            else selected.addAll(matches);
        }
    }

    private static void selectMatching(String expression, Set<Upstream> declared, Set<Upstream> selected) {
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
    }

    private static void checkTransformed(PipelineResource pipeline, Map<String, Resource> sources) {
        if (!(pipeline.serve() instanceof ServeBlock.Inline serve) || serve.sync() == null) {
            return;
        }
        Set<String> tables = declaredTables(pipeline, sources);
        var step = selectedUnion(pipeline, sources);
        var union = new LinkedHashSet<String>();
        if (step != null) for (String name : publishedRefs(pipeline, step.from(), sources, false)) {
            if (tables.contains(name)) union.add(name);
            else for (var source : pipeline.sourceIds()) {
                if (name.startsWith(source + ".")) union.add(name.substring(source.length() + 1));
            }
        }
        var declared = tables.stream().map(name -> new Upstream(null, name)).toList();
        var selected = new LinkedHashSet<Upstream>();
        var affected = new LinkedHashSet<String>();
        for (var sink : serve.sync())
            if (sink.rename() != null && sink.rename().replace() != null) affected.add(sink.source());
        if (!affected.isEmpty()) {
            var bindings = new LinkedHashSet<>(pipeline.sourceBindings());
            var inputs = copyTables(pipeline, sources);
            var steps = new LinkedHashMap<String, Step>();
            if (pipeline.transforms() != null) pipeline.transforms().forEach(transform -> steps.put(transform.id(), transform));
            Set<Upstream> captured = null;
            for (var ref : publishedRefs(pipeline, serve.from(), sources, true)) {
                var assembly = steps.get(ref);
                if (assembly == null) selectLiteral(ref, bindings, inputs, selected);
                else if (AggregateStepRules.bodyOf(assembly, sources) instanceof TransformBody.Join join) {
                    if (captured == null) {
                        var wiring = new Wiring(pipeline, sources);
                        captured = wiring.reachingBindings(serve.from());
                        if (pipeline.view() != null) {
                            var refView = pipeline.view() instanceof ViewBlock.Inline view ? view.from() : ((ViewBlock.Use) pipeline.view()).from();
                            captured.addAll(wiring.reachingBindings(FromClause.list(refView)));
                        }
                    }
                    for (var fact : publishedInputs(assembly, join)) {
                        if (!(fact instanceof FromRef.Literal literal)) continue;
                        var roots = new LinkedHashSet<Upstream>();
                        selectLiteral(literal.ref(), bindings, inputs, roots);
                        for (var root : roots) {
                            boolean repeated = captured.stream().anyMatch(input -> root.table().equals(input.table())
                                    && !input.source().equals(root.source()));
                            selected.add(repeated ? new Upstream(root.source(), literal.ref()) : root);
                        }
                    }
                } else {
                    var roots = new LinkedHashSet<Upstream>();
                    for (var root : publishedRefs(pipeline, assembly.from(), sources, false))
                        selectLiteral(root, bindings, inputs, roots);
                    selected.add(new Upstream(roots.size() == 1 ? roots.getFirst().source() : null, ref));
                }
            }
        }
        // Target names already claimed on each target connection, and which sync element claimed them.
        Map<String, Map<String, String>> claimed = new LinkedHashMap<>();
        List<SyncElement> sync = serve.sync();
        for (int i = 0; i < sync.size(); i++) {
            SyncElement element = sync.get(i);
            checkBlankMapEntries(element.rename(), "serve.sync[" + i + "].rename.map");
            var merged = new LinkedHashSet<String>();
            // A retained replacement may only claim selected inputs. Discovery checks dynamic selectors.
            boolean checkSelected = affected.contains(element.source());
            for (var input : checkSelected ? selected : declared) {
                var table = input.table();
                String key = TableRename.mappingKey(table, input.source(), element.rename());
                String target = TableRename.apply(key, element.rename());
                boolean shared = checkSelected ? step != null || target.equals(table) : union.contains(table);
                if (shared && !merged.add(target)) continue;
                claim(target, table, element, i, claimed);
            }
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

    /**
     * The table names every source of this pipeline declares literally, or an empty set as soon as one
     * selector is dynamic — a regex or an omitted {@code tables}, either of which stands for a set only the
     * runtime knows.
     *
     * <p>A set, because the universe is one: a pipeline may list the same source twice, and one table
     * reached twice is still one table, not two colliding onto a name.
     */
    private static Set<String> declaredTables(PipelineResource pipeline, Map<String, Resource> sources) {
        Set<String> tables = new LinkedHashSet<>();
        for (String sourceId : pipeline.sourceIds()) {
            if (!(sources.get(sourceId) instanceof SourceResource source) || source.tables() == null) {
                return Set.of();
            }
            for (TableRef ref : source.tables()) {
                switch (ref) {
                    case TableRef.Literal literal -> tables.add(literal.name());
                    case TableRef.Spec spec -> tables.add(spec.name());
                    case TableRef.Regex ignored -> {
                        return Set.of();
                    }
                }
            }
        }
        return tables;
    }

    /** Resolve literal declarations per binding. Defer unknown names to discovery. */
    private static Set<Upstream> copyTables(PipelineResource pipeline, Map<String, Resource> byId) {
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
