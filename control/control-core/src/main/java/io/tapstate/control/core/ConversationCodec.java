package io.tapstate.control.core;

import io.tapstate.control.core.ConversationState.Head;
import io.tapstate.control.core.ConversationState.Question;
import io.tapstate.control.core.ConversationState.Run;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.AiConversationStore.Attempt;
import io.tapstate.spi.store.AiConversationStore.Header;
import io.tapstate.spi.store.AiConversationStore.Part;
import io.tapstate.spi.store.AiConversationStore.Turn;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineDraft;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Predicate;

/** The same JSON encoding is used for persisted records, signed proofs and HTTP draft normalization. */
public interface ConversationCodec {
    String writeValueAsString(Object data);
    String canonical(Object data);
    <T> T readValue(String data, Class<T> type);
    void checkMutation(PipelineDraft base, Map<String,Object> view, Map<String,Object> body, String actor);

    // Cursor and proof parsing have separate client-error contracts. Only persisted
    // payloads use the storage diagnostic shared by foreground reads and lease recovery.
    default Head readHead(Header header) {
        return stored(header.id(), header.data(), Head.class, head -> readablePath(head.path())
                && head.titleDependencies() != null && head.dependencies() != null
                && head.generation() != null && head.generation().state() != null);
    }

    default Question readQuestion(Turn turn) {
        return stored(turn.id(), turn.data(), Question.class, question -> question.text() != null
                && question.digest() != null && question.selected() != null
                && readablePath(question.path()) && question.references() != null);
    }

    private static boolean readablePath(ConversationState.Path path) {
        return path != null && path.branch() != null && path.requirements() != null
                && (path.proposal() == null || (path.proposal().dependencies() != null && path.proposal().basis() != null));
    }

    default Run readRun(Attempt attempt) {
        return stored(attempt.turn() + "/" + attempt.id(), attempt.data(), Run.class,
                run -> run.state() != null && run.basis() != null && run.dependencies() != null);
    }

    @SuppressWarnings("unchecked")
    default Map<String, Object> readPart(Part part) {
        String id = part.turn() + "/" + part.attempt() + "/" + part.seq();
        return stored(id, part.data(), LinkedHashMap.class, frame ->
                frame.get("type") instanceof String type && !type.isBlank()
                && (!"text-delta".equals(type) || frame.get("delta") instanceof String)
                && (!type.startsWith("data-") || frame.get("data") != null));
    }

    private <T> T stored(String id, String data, Class<T> type, Predicate<T> valid) {
        T value;
        try { value = readValue(data, type); }
        catch (IllegalArgumentException cause) { throw unreadable(id, cause); }
        if (value == null || !valid.test(value)) throw unreadable(id, null);
        return value;
    }

    static TapstateException unreadable(String id, Throwable cause) {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", id, "field", "data"), cause);
    }

    @SuppressWarnings("unchecked")
    static Map<String,Object> object(Object value) {
        if (value == null) return Map.of();
        if (!(value instanceof Map<?,?>)) throw ConversationState.invalid();
        return (Map<String,Object>) value;
    }
}
