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
 * <p>Check direct literal selections or the tables the pipeline's sources declare. Unknown
 * selections are checked at discovery. Literal map entries are checked even without a selection.
 */
public final class RenameRules {

    private RenameRules() {
    }

    static void validate(Collection<Resource> batch) {
        Map<String, SourceResource> sources = new LinkedHashMap<>();
        Map<String, ServeResource> definitions = new LinkedHashMap<>();
        for (Resource r : batch) {
            if (r instanceof SourceResource s) {
                sources.put(s.id(), s);
            } else if (r instanceof ServeResource definition) {
                definitions.put(definition.id(), definition);
            }
        }
        for (Resource r : batch) {
            if (r instanceof PipelineResource p) {
                checkPipeline(p, sources, definitions);
            }
        }
    }

    /** Only a single explicitly selected Union can own a shared physical landing. */
    public static boolean servesUnion(PipelineResource pipeline) {
        return selectedUnion(pipeline) != null;
    }

    private static FromClause serveInputs(PipelineResource pipeline) {
        return switch (pipeline.serve()) {
            case null -> null;
            case ServeBlock.Inline inline -> inline.from();
            case ServeBlock.Use use -> use.from();
        };
    }

    private static Step selectedUnion(PipelineResource pipeline) {
        FromClause from = serveInputs(pipeline);
        if (!(from instanceof FromClause.Flow flow) || flow.refs().size() != 1
                || !(flow.refs().getFirst() instanceof FromRef.Literal selected) || pipeline.transforms() == null) return null;
        var steps = new LinkedHashMap<String, Step>();
        pipeline.transforms().forEach(step -> steps.put(step.id(), step));
        // Removing each visited step also stops a cyclic declaration.
        var name = selected.ref();
        while (steps.remove(name) instanceof Step.Inline step) {
            if (step.body() instanceof TransformBody.Union) return step;
            if (!preservesTable(step) || !(step.from() instanceof FromClause.Flow inputs)
                    || inputs.refs().size() != 1 || !(inputs.refs().getFirst() instanceof FromRef.Literal ref)) return null;
            name = ref.ref();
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
            if (inline.body() instanceof TransformBody.Union || inline.body() instanceof TransformBody.Filter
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

    private static Set<String> unionTables(PipelineResource pipeline, Set<String> tables) {
        var union = selectedUnion(pipeline);
        if (union == null || !(union.from() instanceof FromClause.Flow flow)) return Set.of();
        var steps = new LinkedHashMap<String, Step>();
        pipeline.transforms().forEach(step -> steps.put(step.id(), step));
        var pending = new java.util.ArrayDeque<>(flow.refs());
        var visited = new LinkedHashSet<String>();
        var selected = new LinkedHashSet<String>();
        while (!pending.isEmpty()) {
            if (!(pending.removeFirst() instanceof FromRef.Literal literal) || !visited.add(literal.ref())) continue;
            var name = literal.ref();
            var step = steps.get(name);
            if (step != null) {
                pending.addAll(publishedInputs(step));
            } else if (tables.contains(name)) {
                selected.add(name);
            } else {
                for (var source : pipeline.sourceIds()) {
                    if (name.startsWith(source + ".")) selected.add(name.substring(source.length() + 1));
                }
            }
        }
        return selected;
    }

    private static void checkPipeline(PipelineResource pipeline, Map<String, SourceResource> sources,
            Map<String, ServeResource> definitions) {
        List<SyncElement> sync = switch (pipeline.serve()) {
            case null -> null;
            case ServeBlock.Inline inline -> inline.sync();
            case ServeBlock.Use use -> definitions.containsKey(use.use()) ? definitions.get(use.use()).sync() : null;
        };
        if (sync == null) return;
        var declared = declaredTables(pipeline, sources);
        var tables = selectedTables(pipeline, declared);
        var union = unionTables(pipeline, tables.keySet());
        // Target names already claimed on each target connection, and which sync element claimed them.
        Map<String, Map<String, String>> claimed = new LinkedHashMap<>();
        for (int i = 0; i < sync.size(); i++) {
            SyncElement element = sync.get(i);
            checkBlankMapEntries(element.rename(), "serve.sync[" + i + "].rename.map");
            var merged = new LinkedHashSet<String>();
            for (var input : tables.entrySet()) {
                String table = input.getKey();
                String qualified = input.getValue() + "." + table;
                var rule = element.rename();
                String target = rule != null && rule.map() != null && !rule.map().containsKey(table)
                        && !declared.containsKey(qualified) && !tables.containsKey(qualified)
                        && rule.map().containsKey(qualified) ? rule.map().get(qualified) : TableRename.apply(table, rule);
                if (union.contains(table) && !merged.add(target)) continue;
                claim(target, table, element, i, claimed);
            }
        }
    }

    /** Trace only the outputs reaching this serve. Keep known literals alongside dynamic inputs. */
    private static Map<String, String> selectedTables(PipelineResource pipeline, Map<String, String> declared) {
        if (!(serveInputs(pipeline) instanceof FromClause.Flow flow)) return declared;
        var steps = new LinkedHashMap<String, Step>();
        if (pipeline.transforms() != null) pipeline.transforms().forEach(step -> steps.put(step.id(), step));
        var selected = new LinkedHashMap<String, String>();
        // A Union also reserves its landing against other declared tables.
        if (servesUnion(pipeline)) selected.putAll(declared);
        var pending = new java.util.ArrayDeque<>(flow.refs());
        var visited = new LinkedHashSet<FromRef>();
        while (!pending.isEmpty()) {
            var ref = pending.removeFirst();
            if (!visited.add(ref)) continue;
            if (ref instanceof FromRef.Regex regex) {
                selectMatching(regex.pattern(), declared, selected, steps.keySet(), pending);
                continue;
            }
            String name = ((FromRef.Literal) ref).ref();
            if (steps.containsKey(name)) {
                pending.addAll(publishedInputs(steps.get(name)));
                continue;
            }
            for (var source : pipeline.sources()) {
                String binding = source.binding();
                if (name.startsWith(binding + ".")) {
                    selected.put(name.substring(binding.length() + 1), source.id());
                } else if (name.equals(binding)) {
                    declared.forEach((table, owner) -> {
                        if (owner.equals(source.id())) selected.put(table, owner);
                    });
                } else if (source.id().equals(declared.get(name))) {
                    selected.put(name, source.id());
                }
            }
        }
        return selected;
    }

    private static void selectMatching(String expression, Map<String, String> declared, Map<String, String> selected,
            Set<String> steps, Collection<FromRef> pending) {
        java.util.regex.Pattern pattern;
        try {
            pattern = java.util.regex.Pattern.compile(expression);
        } catch (java.util.regex.PatternSyntaxException invalid) {
            return; // Leave malformed selectors to the selector diagnostic.
        }
        declared.forEach((name, owner) -> {
            if (pattern.matcher(name).matches() || pattern.matcher(owner).matches()
                    || pattern.matcher(owner + "." + name).matches()) selected.put(name, owner);
        });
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

    /** A physical name reached twice still denotes one table. Defer unknown names to discovery. */
    private static Map<String, String> declaredTables(PipelineResource pipeline, Map<String, SourceResource> sources) {
        var tables = new LinkedHashMap<String, String>();
        for (String sourceId : pipeline.sourceIds()) {
            SourceResource source = sources.get(sourceId);
            if (source == null || source.tables() == null) continue;
            for (TableRef ref : source.tables()) {
                switch (ref) {
                    case TableRef.Literal literal -> tables.putIfAbsent(literal.name(), sourceId);
                    case TableRef.Spec spec -> tables.putIfAbsent(spec.name(), sourceId);
                    case TableRef.Regex ignored -> { }
                }
            }
        }
        return tables;
    }
}
