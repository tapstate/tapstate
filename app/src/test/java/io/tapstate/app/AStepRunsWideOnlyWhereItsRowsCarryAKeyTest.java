package io.tapstate.app;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.NodeParallelism;
import io.tapstate.core.lifecycle.ParallelismBudget;
import io.tapstate.core.model.ExecutionSpec;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.SyncElement;
import io.tapstate.core.model.TransformBody;
import io.tapstate.runtime.engine.ExecutionShape;
import io.tapstate.runtime.engine.SinkTarget;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * A step asked to run on several processors routes its input by the key of the rows reaching it, so it can
 * only run that way where those rows carry one - and which columns make up the key is a property of the stream
 * at that point of the graph, not of the table it started from. A projection can move the key to a new name
 * or take it away; an unwind's rows are elements rather than the rows the key identified.
 *
 * <p>Each case below changes only what sits between the source and the wide step, so a walk that read the
 * table's key and ignored the steps in between reddens on the rename, the drop and the unwind alike.
 */
class AStepRunsWideOnlyWhereItsRowsCarryAKeyTest {

    private static Step wide(String id, String from) {
        return Step.inline(id, FromClause.list(FromRef.literal(from)), new TransformBody.Js("row"),
                new ExecutionSpec(4, null), null);
    }

    private static Step plain(String id, String from, TransformBody body) {
        return Step.inline(id, FromClause.list(FromRef.literal(from)), body, null);
    }

    private static PipelineResource pipeline(Step... steps) {
        return new PipelineResource("p", null, List.of(SourceRef.bare("src")), List.of(steps),
                null, null, null, null);
    }

    private static ExecutionShapes.Graph graph(Map<String, List<String>> tableKeys, List<String> stepIds) {
        return new ExecutionShapes.Graph(
                ref -> {
                    String name = ((FromRef.Literal) ref).ref();
                    return name.equals("orders") ? List.of("src") : List.of(name);
                },
                Map.of("src", "orders"),
                tableKeys,
                Map.of(),
                Map.of(),
                Map.of());
    }

    private static ExecutionShape shape(Map<String, List<String>> tableKeys, Step... steps) {
        return ExecutionShapes.of("p", pipeline(steps), 2, ParallelismBudget.DEFAULTS,
                graph(tableKeys, java.util.Arrays.stream(steps).map(Step::id).toList()), List.of());
    }

    @Test
    void onlyTheSelectedInputPathPreservesOrderBeforeParallelWriters() {
        var four = new ExecutionSpec(4, null);
        var filter = Step.inline("visible", FromClause.list(FromRef.literal("orders")),
                new TransformBody.Filter("after.active"), four, null);
        var map = Step.inline("rename", FromClause.list(FromRef.literal("visible")),
                new TransformBody.MapProjection(Map.of("number", FieldRule.rename("order_no"))), four, null);
        var sync = new SyncElement("s", "dest", null, null, null, null, null, List.of("number"), null);
        var pipeline = new PipelineResource("p", null, List.of(SourceRef.bare("src")),
                List.of(filter, map, wide("independent", "orders")), null,
                new ServeBlock.Inline(null, FromClause.list(FromRef.literal("rename")), List.of(sync), null, null),
                null, null);
        var sink = new ExecutionShapes.Sink("serve.s", four, Map.of("orders",
                new SinkTarget("orders", List.of("number"), true)));
        var shape = ExecutionShapes.of("p", pipeline, 2, ParallelismBudget.DEFAULTS,
                graph(Map.of("orders", List.of("id")), List.of("visible", "rename", "independent")), List.of(sink));
        for (String step : List.of("visible", "rename")) {
            assertThat(shape.nodes().get(step).requested()).isEqualTo(4);
            assertThat(shape.nodes().get(step).effective()).isOne();
            assertThat(shape.nodes().get(step).reasons()).containsExactly("match-key-order");
        }
        assertThat(shape.effectiveOf("independent")).isEqualTo(4);
        assertThat(shape.effectiveOf("serve.s")).isEqualTo(4);
    }

    @Test
    void anUncoordinatedUniqueSinkAlsoPreservesUpstreamTransformOrderWhileRunningWide() {
        var four = new ExecutionSpec(4, null);
        var transform = Step.inline("enrich", FromClause.list(FromRef.literal("orders")),
                new TransformBody.Filter("after.active"), four, null);
        var sync = new SyncElement("s", "dest", null, null, null, null, null, List.of("order_no"), null);
        var pipeline = new PipelineResource("p", null, List.of(SourceRef.bare("src")),
                List.of(transform), null,
                new ServeBlock.Inline(null, FromClause.list(FromRef.literal("enrich")), List.of(sync), null, null),
                null, null);
        var sink = new ExecutionShapes.Sink("serve.s", four, Map.of("orders",
                new SinkTarget("orders", List.of("order_no"), SinkTarget.MatchMode.UNCOORDINATED_UNIQUE)));
        var shape = ExecutionShapes.of("p", pipeline, 2, ParallelismBudget.DEFAULTS,
                graph(Map.of("orders", List.of("id")), List.of("enrich")), List.of(sink));
        assertThat(shape.nodes().get("enrich").effective()).isOne();
        assertThat(shape.nodes().get("enrich").reasons()).containsExactly("match-key-order");
        assertThat(shape.effectiveOf("serve.s")).isEqualTo(4);
    }

    @Test
    void aNonUniqueMatchSinkPreservesUpstreamTransformOrderOnBothNativeAndSerialWriters() {
        var four = new ExecutionSpec(4, null);
        var filter = Step.inline("visible", FromClause.list(FromRef.literal("orders")),
                new TransformBody.Filter("after.active"), four, null);
        var map = Step.inline("project", FromClause.list(FromRef.literal("visible")),
                new TransformBody.MapProjection(Map.of("customer_id", FieldRule.rename("cust_no"))), four, null);
        var sync = new SyncElement("s", "dest", null, null, null, null, null, List.of("customer_id"), null);
        var pipeline = new PipelineResource("p", null, List.of(SourceRef.bare("src")),
                List.of(filter, map, wide("independent", "orders")), null,
                new ServeBlock.Inline(null, FromClause.list(FromRef.literal("project")), List.of(sync), null, null),
                null, null);
        var nonUniqueTarget = new SinkTarget("orders", List.of("customer_id"), SinkTarget.MatchMode.NON_UNIQUE);
        var nativeSink = new ExecutionShapes.Sink("serve.s", four, Map.of("orders", nonUniqueTarget));
        var nativeShape = ExecutionShapes.of("p", pipeline, 2, ParallelismBudget.DEFAULTS,
                graph(Map.of("orders", List.of("id")), List.of("visible", "project", "independent")),
                List.of(nativeSink));
        for (String step : List.of("visible", "project")) {
            assertThat(nativeShape.nodes().get(step).effective()).isOne();
            assertThat(nativeShape.nodes().get(step).reasons()).containsExactly("match-key-order");
        }
        assertThat(nativeShape.effectiveOf("independent")).isEqualTo(4);
        assertThat(nativeShape.effectiveOf("serve.s")).isEqualTo(4);

        var serialSink = new ExecutionShapes.Sink("serve.s", new ExecutionSpec(1, null),
                Map.of("orders", nonUniqueTarget));
        var serialShape = ExecutionShapes.of("p", pipeline, 2, ParallelismBudget.DEFAULTS,
                graph(Map.of("orders", List.of("id")), List.of("visible", "project", "independent")),
                List.of(serialSink));
        for (String step : List.of("visible", "project")) {
            assertThat(serialShape.nodes().get(step).effective()).isOne();
            assertThat(serialShape.nodes().get(step).reasons()).containsExactly("match-key-order");
        }
        assertThat(serialShape.isNative("serve.s")).isFalse();
        assertThat(serialShape.sinkTargets().get("serve.s").get("orders").nonUniqueMatchFields()).isTrue();
    }

    @Test
    void aStepReadingAKeyedTableRunsWideAndRoutesByTheTablesKey() {
        ExecutionShape shape = shape(Map.of("orders", List.of("id")), wide("w", "orders"));

        assertThat(shape.isNative("w")).isTrue();
        assertThat(shape.localOf("w")).isEqualTo(2);
        assertThat(shape.inputKeysOf("w")).isEqualTo(Map.of("orders", List.of("id")));
        assertThat(shape.nodes().get("w").origin()).isEqualTo(NodeParallelism.Origin.EXPLICIT);
    }

    @Test
    void aKeyMovedByAProjectionIsRoutedUnderItsNewName() {
        Map<String, FieldRule> rename = new LinkedHashMap<>();
        rename.put("order_id", FieldRule.rename("id"));
        ExecutionShape shape = shape(Map.of("orders", List.of("id")),
                plain("moved", "orders", new TransformBody.MapProjection(rename)),
                wide("w", "moved"));

        assertThat(shape.inputKeysOf("w")).isEqualTo(Map.of("orders", List.of("order_id")));
    }

    @Test
    void branchesOfOneStreamThatKeyItDifferentlyLeaveNothingToRouteBy() {
        Map<String, FieldRule> rename = new LinkedHashMap<>();
        rename.put("order_id", FieldRule.rename("id"));
        Step moved = plain("moved", "orders", new TransformBody.MapProjection(rename));
        Step kept = plain("kept", "orders", new TransformBody.Js("row"));

        assertRefused(shape -> shape(Map.of("orders", List.of("id")), moved, kept, union("kept", "moved")));
        assertRefused(shape -> shape(Map.of("orders", List.of("id")), moved, kept, union("moved", "kept")));
    }

    @Test
    void branchesOfOneStreamThatKeepItsKeyStillRunWide() {
        Step filtered = plain("filtered", "orders", new TransformBody.Js("row"));
        Step kept = plain("kept", "orders", new TransformBody.Js("row"));

        ExecutionShape shape = shape(Map.of("orders", List.of("id")), filtered, kept, union("kept", "filtered"));

        assertThat(shape.isNative("w")).isTrue();
        assertThat(shape.inputKeysOf("w")).isEqualTo(Map.of("orders", List.of("id")));
    }

    private static Step union(String first, String second) {
        return Step.inline("w", FromClause.list(FromRef.literal(first), FromRef.literal(second)),
                new TransformBody.Js("row"), new ExecutionSpec(4, null), null);
    }

    @Test
    void aKeyTakenAwayByAProjectionLeavesNothingToRouteBy() {
        assertRefused(shape -> shape(Map.of("orders", List.of("id")),
                plain("dropped", "orders", new TransformBody.MapProjection(Map.of("id", FieldRule.drop()))),
                wide("w", "dropped")));
        assertRefused(shape -> shape(Map.of("orders", List.of("id")),
                plain("overwritten", "orders",
                        new TransformBody.MapProjection(Map.of("id", FieldRule.literal(7)))),
                wide("w", "overwritten")));
    }

    @Test
    void anUnwindsRowsAreNotTheRowsTheKeyIdentified() {
        assertRefused(shape -> shape(Map.of("orders", List.of("id")),
                plain("lines", "orders", new TransformBody.Unwind("items", null, null, null, null)),
                wide("w", "lines")));
    }

    @Test
    void aKeylessTableRefusesAWrittenWidthButRunsAtItsDefault() {
        assertRefused(shape -> shape(Map.of("orders", List.of()), wide("w", "orders")));

        ExecutionShape byDefault = shape(Map.of("orders", List.of()), plain("d", "orders", new TransformBody.Js("row")));
        assertThat(byDefault.isNative("d")).isFalse();
        assertThat(byDefault.nodes().get("d").scope()).isEqualTo(NodeParallelism.Scope.TOTAL_ONE);
        assertThat(byDefault.nodes().get("d").origin()).isEqualTo(NodeParallelism.Origin.NODE_DEFAULT);
    }

    @Test
    void aWidthNoBudgetAllowsIsRefusedNamingEachCandidate() {
        Step tooWide = Step.inline("w", FromClause.list(FromRef.literal("orders")), new TransformBody.Js("row"),
                new ExecutionSpec(100, null), null);

        assertThatThrownBy(() -> ExecutionShapes.of("p", pipeline(tooWide), 1, ParallelismBudget.DEFAULTS,
                graph(Map.of("orders", List.of("id")), List.of("w")), List.of()))
                .isInstanceOfSatisfying(TapstateException.class, refused -> {
                    assertThat(refused.code()).isEqualTo(ActuationError.NO_SAFE_PARALLELISM);
                    assertThat(refused.args()).containsEntry("node", "w").containsEntry("requested", 100)
                            .containsEntry("members", 1)
                            .containsEntry("candidates", "100 per member breaks max-local-parallelism");
                });
    }

    private static void assertRefused(java.util.function.Function<Void, ExecutionShape> build) {
        assertThatThrownBy(() -> build.apply(null))
                .isInstanceOfSatisfying(TapstateException.class, refused -> {
                    assertThat(refused.code()).isEqualTo(ActuationError.PARALLELISM_NEEDS_A_KEY);
                    assertThat(refused.args()).containsEntry("node", "w").containsEntry("requested", 4)
                            .containsEntry("reason", "key-not-derivable");
                });
    }
}
