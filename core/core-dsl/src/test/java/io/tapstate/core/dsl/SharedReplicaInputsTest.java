package io.tapstate.core.dsl;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.JoinEngine;
import io.tapstate.core.model.NestRoot;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.Srs;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SharedReplicaInputsTest {
    @ParameterizedTest
    @ValueSource(strings = {"nest", "join", "aggregate"})
    void checksOnlyNodesFeedingTheOperatorAndNamesTheSourceAndBinding(String operator) {
        var input = FromRef.literal("orders_node.orders");
        var via = Step.inline("filtered", FromClause.list(input), new TransformBody.Filter("true"), null);
        var aliases = FromClause.aliases(Map.of("rows", input));
        var stateful = switch (operator) {
            case "nest" -> Step.inline("stateful", aliases,
                    new TransformBody.Nest("id", null, new NestRoot("rows", List.of("id"), null, null, List.of())), null);
            case "join" -> Step.inline("stateful", aliases, new TransformBody.Join(JoinEngine.BUILTIN, "SELECT id FROM rows"), null);
            case "aggregate" -> Step.inline("stateful", FromClause.list(FromRef.literal(via.id())),
                    new TransformBody.Aggregate(List.of("id"), null, Map.of(), Map.of()), null);
            default -> throw new AssertionError(operator);
        };
        var copy = Step.inline("copy_filter", FromClause.list(FromRef.literal("copy_node.orders")),
                new TransformBody.Filter("true"), null);
        var enabled = Map.<String, Resource>of("crm", source("crm", true), "copy", source("copy", false));
        var disabled = Map.<String, Resource>of("crm", source("crm", false), "copy", source("copy", false));
        var shared = pipeline(true, via, stateful, copy);
        assertThat(SharedReplicaInputs.resolve(shared, enabled))
                .containsExactly(new SharedReplicaInputs.Dependency("orders_node", "orders", operator));
        SharedReplicaInputs.requireSharedReading(shared, enabled);
        assertThatThrownBy(() -> SharedReplicaInputs.requireSharedReading(pipeline(false, via, stateful, copy), enabled))
                .isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(SharedReplicaInputs.Error.PIPELINE_SHARED_SRS_REQUIRED);
                    assertThat(error.args()).containsEntry("source", "crm").containsEntry("node", "orders_node")
                            .containsEntry("operator", operator);
                });
        assertThatThrownBy(() -> SharedReplicaInputs.requireSharedReading(shared, disabled))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(SharedReplicaInputs.Error.PIPELINE_SOURCE_SRS_DISABLED));
    }

    private static PipelineResource pipeline(boolean shared, Step... steps) {
        return new PipelineResource("flow", null,
                List.of(SourceRef.of("crm", shared, Map.of(), "orders_node"),
                        SourceRef.of("copy", false, Map.of(), "copy_node")), List.of(steps), null, null, null, null);
    }

    private static SourceResource source(String id, boolean enabled) {
        return new SourceResource(id, null, "connector", Map.of(), null, null,
                new Srs(null, null, null, null, enabled), null);
    }
}
