package io.tapstate.core.dsl;

import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.ViewBlock;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/** Physical table spellings established by explicit source-qualified call-site inputs. */
public final class PipelinePhysicalTables {
    private PipelinePhysicalTables() {}

    /** Visits declarations only, including routes separate from the selected terminal. */
    public static void forEachExplicitTable(PipelineResource pipeline, Consumer<String> consumer) {
        if (pipeline.transforms() != null)
            pipeline.transforms().forEach(step -> visit(step.from(), pipeline, consumer));
        if (pipeline.view() instanceof ViewBlock.Inline view) visit(view.from(), pipeline, consumer);
        if (pipeline.view() instanceof ViewBlock.Use view) visit(view.from(), pipeline, consumer);
        if (pipeline.serve() instanceof ServeBlock.Inline serve) visit(serve.from(), pipeline, consumer);
        if (pipeline.serve() instanceof ServeBlock.Use serve) visit(serve.from(), pipeline, consumer);
    }

    /** Filters known source declarations by all routes that select runtime source vertices. */
    public static Map<String, Set<String>> selectedTables(PipelineResource pipeline,
            Map<String, ? extends Collection<String>> declarations) {
        var clauses = new ArrayList<FromClause>();
        if (pipeline.transforms() != null) pipeline.transforms().forEach(step -> clauses.add(step.from()));
        if (pipeline.view() instanceof ViewBlock.Inline view) clauses.add(FromClause.list(view.from()));
        if (pipeline.view() instanceof ViewBlock.Use view) clauses.add(FromClause.list(view.from()));
        if (pipeline.serve() instanceof ServeBlock.Inline serve) clauses.add(serve.from());
        if (pipeline.serve() instanceof ServeBlock.Use serve) clauses.add(serve.from());
        return selectedTables(pipeline.sourceBindings(), clauses, declarations);
    }

    /** The graph compiler can use the same route selection before constructing a Pipeline. */
    public static Map<String, Set<String>> selectedTables(Collection<String> bindings,
            Collection<? extends FromClause> clauses,
            Map<String, ? extends Collection<String>> declarations) {
        var refs = new ArrayList<FromRef>();
        for (FromClause from : clauses) {
            if (from instanceof FromClause.Flow flow) refs.addAll(flow.refs());
            if (from instanceof FromClause.Aliases aliases) refs.addAll(aliases.aliases().values());
        }
        var selected = new LinkedHashMap<String, Set<String>>();
        for (String binding : bindings) {
            var known = declarations.get(binding);
            var candidates = new LinkedHashSet<String>();
            if (known != null) candidates.addAll(known);
            if (known == null || known.isEmpty()) {
                for (FromRef ref : refs) {
                    if (ref instanceof FromRef.Literal literal && literal.ref().startsWith(binding + "."))
                        candidates.add(literal.ref().substring(binding.length() + 1));
                }
            }
            var tables = new LinkedHashSet<String>();
            if (clauses.isEmpty()) tables.addAll(candidates);
            for (FromRef ref : refs) {
                if (ref instanceof FromRef.Literal literal) {
                    String token = literal.ref();
                    for (String table : candidates) {
                        if (token.equals(binding) || token.equals(table) || token.equals(binding + "." + table)) tables.add(table);
                    }
                } else {
                    Pattern pattern;
                    try {
                        pattern = Pattern.compile(((FromRef.Regex) ref).pattern());
                    } catch (PatternSyntaxException invalid) {
                        continue; // The selector's consumer retains its syntax diagnostic.
                    }
                    for (String table : candidates) {
                        if (pattern.matcher(binding).matches() || pattern.matcher(table).matches()
                                || pattern.matcher(binding + "." + table).matches()) tables.add(table);
                    }
                }
            }
            selected.put(binding, Set.copyOf(tables));
        }
        return Map.copyOf(selected);
    }

    private static void visit(FromClause from, PipelineResource pipeline, Consumer<String> consumer) {
        if (from instanceof FromClause.Flow flow) flow.refs().forEach(ref -> visit(ref, pipeline, consumer));
        if (from instanceof FromClause.Aliases aliases)
            aliases.aliases().values().forEach(ref -> visit(ref, pipeline, consumer));
    }

    private static void visit(FromRef from, PipelineResource pipeline, Consumer<String> consumer) {
        if (!(from instanceof FromRef.Literal literal)) return;
        int dot = literal.ref().indexOf('.');
        if (dot > 0 && pipeline.sourceBindings().contains(literal.ref().substring(0, dot)))
            consumer.accept(literal.ref().substring(dot + 1));
    }
}
