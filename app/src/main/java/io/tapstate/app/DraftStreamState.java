package io.tapstate.app;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.tapstate.core.dsl.JsNodeModel;
import io.tapstate.core.dsl.NodeColumns;
import io.tapstate.core.dsl.NodeModelDerivation.StreamOutput;
import io.tapstate.core.dsl.NodeModelEvidence;
import io.tapstate.spi.sink.TargetTable;
import io.tapstate.spi.store.DraftModelStore.SavedStage;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** The public model carries field and key evidence. Store only the remaining state needed by the next rule. */
final class DraftStreamState {
    private static final ObjectMapper JSON = new ObjectMapper().disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    private record State(NodeColumns columns, List<Integer> unavailableAt, TargetTable assemblyBase) {}
    record Restored(NodeColumns columns, NodeModelEvidence evidence, TargetTable assemblyBase) {}

    private DraftStreamState() {}

    static String encode(StreamOutput output, TargetTable assemblyBase) {
        var positions = new ArrayList<Integer>();
        var keys = output.evidence().identities();
        for (int i = 0; i < keys.size(); i++) {
            if (keys.get(i).unavailable() != null) positions.add(i);
        }
        try {
            return JSON.writeValueAsString(new State(assemblyBase == null ? output.columns() : null, positions, assemblyBase));
        } catch (JsonProcessingException failure) {
            throw new IllegalStateException("cannot encode draft stream state", failure);
        }
    }

    private static List<NodeModelEvidence.Candidate> candidates(Object value) {
        return JSON.convertValue(value, new TypeReference<List<NodeModelEvidence.Candidate>>() {});
    }

    /** Recheck the selected components against the same snapshot the editor showed. */
    static NodeModelEvidence matchEvidence(Map<?, ?> model, List<String> selected) {
        var fields = new LinkedHashMap<String, NodeModelEvidence.Field>();
        if (model.get("fieldEvidence") instanceof Map<?, ?> evidence) {
            for (var name : selected) {
                var field = evidence.get(name);
                if (field != null) fields.put(name, JSON.convertValue(field, NodeModelEvidence.Field.class));
            }
        }
        var keys = model.get("candidateKeys") instanceof List<?> values ? candidates(values)
                : List.<NodeModelEvidence.Candidate>of();
        return new NodeModelEvidence(fields, keys, null);
    }

    static Restored restore(SavedStage saved) {
        try {
            var state = JSON.readValue(saved.stateJson(), State.class);
            var model = JSON.readTree(saved.modelJson());
            var fields = JSON.convertValue(model.required("fieldEvidence"),
                    new TypeReference<LinkedHashMap<String, NodeModelEvidence.Field>>() {});
            var accepted = candidates(model.required("candidateKeys")).iterator();
            var unavailable = candidates(model.required("unavailableKeys")).iterator();
            var positions = state.unavailableAt().iterator();
            Integer next = positions.hasNext() ? positions.next() : null;
            var keys = new ArrayList<NodeModelEvidence.Candidate>();
            while (accepted.hasNext() || unavailable.hasNext()) {
                if (next != null && next == keys.size()) {
                    keys.add(unavailable.next());
                    next = positions.hasNext() ? positions.next() : null;
                } else keys.add(accepted.next());
            }
            if (next != null) return null;
            var scripts = model.has("scriptExits") ? JSON.convertValue(model.get("scriptExits"),
                    new TypeReference<Map<String, Map<JsNodeModel.Case, NodeModelEvidence.ScriptExit>>>() {})
                    : Map.<String, Map<JsNodeModel.Case, NodeModelEvidence.ScriptExit>>of();
            var reason = model.has("modelUncertainty") ? JSON.treeToValue(model.get("modelUncertainty"), NodeModelEvidence.Reason.class) : null;
            if (state.columns() == null && state.assemblyBase() == null) return null;
            return new Restored(state.columns(), new NodeModelEvidence(fields, keys, reason, scripts), state.assemblyBase());
        } catch (JsonProcessingException | RuntimeException incompatible) {
            // This auxiliary state is optional. The caller can derive from the captured inputs.
            return null;
        }
    }
}
