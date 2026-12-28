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
        var literals = new LinkedHashSet<String>();
        var expressions = new LinkedHashSet<String>();
        for (FromClause from : clauses) {
            Collection<FromRef> refs = from instanceof FromClause.Flow flow ? flow.refs()
                    : ((FromClause.Aliases) from).aliases().values();
            for (FromRef ref : refs) {
                if (ref instanceof FromRef.Literal literal) literals.add(literal.ref());
                else expressions.add(((FromRef.Regex) ref).pattern());
            }
        }
        var explicit = new LinkedHashMap<String, Set<String>>();
        for (String token : literals) {
            int dot = token.indexOf('.');
            if (dot > 0 && bindings.contains(token.substring(0, dot)))
                explicit.computeIfAbsent(token.substring(0, dot), ignored -> new LinkedHashSet<>()).add(token.substring(dot + 1));
        }
        var patterns = new ArrayList<Pattern>();
        for (String expression : expressions) {
            try {
                patterns.add(Pattern.compile(expression));
            } catch (PatternSyntaxException invalid) {
                // The selector's consumer retains its syntax diagnostic.
            }
        }
        var selected = new LinkedHashMap<String, Set<String>>();
        for (String binding : bindings) {
            var known = declarations.get(binding);
            var candidates = new LinkedHashSet<String>();
            if (known != null) candidates.addAll(known);
            // A declaration set can describe only one selected output. Explicit routes
            // elsewhere in the Pipeline still establish additional physical names.
            candidates.addAll(explicit.getOrDefault(binding, Set.of()));
            var tables = new LinkedHashSet<String>();
            if (clauses.isEmpty() || literals.contains(binding)
                    || patterns.stream().anyMatch(pattern -> pattern.matcher(binding).matches())) {
                tables.addAll(candidates);
            } else {
                for (String table : candidates) {
                    String qualified = binding + "." + table;
                    if (literals.contains(table) || literals.contains(qualified)
                            || patterns.stream().anyMatch(pattern -> pattern.matcher(table).matches()
                                    || pattern.matcher(qualified).matches())) tables.add(table);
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
