package io.tapstate.cli;

import java.util.LinkedHashMap;
import java.util.Map;

/** Renders the typed explanation without mixing it with a separate cluster observation. */
final class PipelineExplanationOutput {
    private PipelineExplanationOutput() {}

    static Map<String, Object> fields(ExplainOutcome.Found answer) {
        var next = answer.next();
        var pending = answer.pending();
        return fields("pipelineId", answer.pipelineId(), "state", answer.state(),
                "kind", answer.kind(), "message", answer.message(), "observedAt", answer.observedAt(),
                "observedAgeMillis", answer.observedAgeMillis(), "freshness", answer.freshness(),
                "evidence", answer.evidence().stream().map(reading ->
                        fields("source", reading.source(), "field", reading.field(), "value", reading.value())).toList(),
                "cannotSay", answer.cannotSay(), "next", next == null ? null :
                        fields("action", next.action(), "message", next.message()),
                "pending", pending == null ? null : fields("reason", pending.reason()),
                "plan", answer.plan() == null ? null : planFields(answer.plan()),
                "awaitingRebalance", answer.awaitingRebalance(),
                "rollups", answer.rollups().stream().map(rollup ->
                        fields("step", rollup.step(), "level", rollup.level(), "embed", rollup.embed(),
                                "field", rollup.field(), "function", rollup.function(), "argument", rollup.argument(),
                                "filter", rollup.filter(), "references", rollup.references())).toList(),
                "aggregates", answer.aggregates().stream().map(aggregate ->
                        fields("step", aggregate.step(), "entriesPerRow", aggregate.entriesPerRow(),
                                "keptInputFields", aggregate.keptInputFields(), "inputRows", aggregate.inputRows(),
                                "estimatedEntries", aggregate.estimatedEntries(), "storedEntries", aggregate.storedEntries()))
                        .toList());
    }

    private static Map<String, Object> planFields(ExplainOutcome.Plan plan) {
        var replaced = plan.replaces();
        return fields("claimGeneration", plan.claimGeneration(), "executionGeneration", plan.executionGeneration(),
                "topologyRevision", plan.topologyRevision(), "members", plan.members(), "plannedAt", plan.plannedAt(),
                "nodes", plan.nodes().stream().map(PipelineExplanationOutput::nodeFields).toList(),
                "replaces", replaced == null ? null : fields("executionGeneration", replaced.executionGeneration(),
                        "members", replaced.members(), "plannedAt", replaced.plannedAt()));
    }

    private static Map<String, Object> nodeFields(ExplainOutcome.PlanNode node) {
        var resources = node.resources();
        var change = node.change();
        return fields("node", node.node(), "requested", node.requested(), "requestedOrigin", node.requestedOrigin(),
                "scope", node.scope(), "memberCount", node.memberCount(), "computedLocal", node.computedLocal(),
                "effective", node.effective(), "reasons", node.reasons(), "maxRecords", node.maxRecords(),
                "maxWaitMillis", node.maxWaitMillis(), "resources", resources == null ? null :
                        fields("writers", resources.writers(), "connectorMode", resources.connectorMode(),
                                "connectorInstances", resources.connectorInstances(),
                                "bufferedRecords", resources.bufferedRecords(), "edgeQueueRecords", resources.edgeQueueRecords()),
                "change", change == null ? null : fields("previousEffective", change.previousEffective(),
                        "causes", change.causes()));
    }

    private static Map<String, Object> fields(Object... pairs) {
        Map<String, Object> result = new LinkedHashMap<>();
        for (int i = 0; i < pairs.length; i += 2) {
            if (pairs[i + 1] != null) {
                result.put((String) pairs[i], pairs[i + 1]);
            }
        }
        return result;
    }
}
