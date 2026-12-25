package io.tapstate.control.core;

import io.tapstate.spi.store.PipelineDraft;
import java.util.Map;

/** The same JSON encoding is used for persisted records, signed proofs and HTTP draft normalization. */
public interface ConversationCodec {
    String writeValueAsString(Object data);
    String canonical(Object data);
    <T> T readValue(String data, Class<T> type);
    void checkMutation(PipelineDraft base, Map<String,Object> view, Map<String,Object> body, String actor);

    @SuppressWarnings("unchecked")
    static Map<String,Object> object(Object value) {
        if (value == null) return Map.of();
        if (!(value instanceof Map<?,?>)) throw ConversationState.invalid();
        return (Map<String,Object>) value;
    }
}
