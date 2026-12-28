package io.tapstate.core.dsl;

import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.ViewBlock;
import java.util.function.Consumer;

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
