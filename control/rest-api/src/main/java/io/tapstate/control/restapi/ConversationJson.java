package io.tapstate.control.restapi;

import io.tapstate.control.core.ConversationCodec;
import io.tapstate.control.core.ConversationReview;
import io.tapstate.spi.store.PipelineDraft;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.SerializationFeature;
import java.util.LinkedHashMap;
import java.util.Map;

import static io.tapstate.control.core.ConversationState.changed;
import static io.tapstate.control.core.ConversationState.invalid;

public record ConversationJson(ObjectMapper json) implements ConversationCodec {
    @Override public String writeValueAsString(Object data) { return json.writeValueAsString(data); }
    @Override public String canonical(Object data) {
        return json.writer().with(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS).writeValueAsString(data);
    }
    @Override public <T> T readValue(String data, Class<T> type) {
        try { return json.readValue(data, type); }
        catch (tools.jackson.core.JacksonException e) { throw new IllegalArgumentException(e); }
    }

    @Override public void checkMutation(PipelineDraft base, Map<String,Object> view, Map<String,Object> body, String actor) {
        var expected = new LinkedHashMap<>(PipelineDraftJson.write(json, base));
        expected.put("wizard", AssistantWizardJson.wire(view, AssistantWizardJson.object(expected.get("wizard"))));
        try {
            var target = PipelineDraftJson.read(json, expected, base.pipelineId(), base.revision() + 1, actor);
            var actual = PipelineDraftJson.read(json, body, base.pipelineId(), base.revision() + 1, actor);
            if (!actual.equals(target)
                    || !ConversationReview.projectionOrders(body).equals(ConversationReview.projectionOrders(expected)))
                throw changed();
        } catch (IllegalArgumentException | tools.jackson.core.JacksonException ex) {
            throw invalid();
        }
    }
}
