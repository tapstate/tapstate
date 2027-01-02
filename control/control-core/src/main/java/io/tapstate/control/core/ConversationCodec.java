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
import java.util.Set;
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
                run -> run.state() != null && run.basis() != null && run.dependencies() != null
                        && run.bytes() >= 0 && run.bytes() < ConversationTurns.ALLOWANCE
                        && run.through() >= 0 && run.through() <= ConversationTurns.MAX_PARTS
                        && (attempt.leaseUntil() == 0 || run.through() < ConversationTurns.MAX_PARTS));
    }

    @SuppressWarnings("unchecked")
    default Map<String, Object> readPart(Part part) {
        String id = part.turn() + "/" + part.attempt() + "/" + part.seq();
        return stored(id, part.data(), LinkedHashMap.class, ConversationFrames::readable);
    }

    @SuppressWarnings("unchecked")
    default Map<String, Object> readReceipt(String conversation, String action, String data) {
        return stored(conversation + "/" + action, data, LinkedHashMap.class,
                receipt -> readableReceipt(conversation, receipt));
    }

    private static boolean readableReceipt(String conversation, Map<?, ?> receipt) {
        return hash(receipt.get("digest"))
                && (readableReviewReceipt(receipt) || readableTurnReceipt(conversation, receipt));
    }

    private static boolean readableReviewReceipt(Map<?, ?> receipt) {
        return receipt.keySet().equals(Set.of("digest", "status", "revision", "draftETag"))
                && ("applied".equals(receipt.get("status")) || "rejected".equals(receipt.get("status")))
                && positiveLong(receipt.get("revision"))
                && readableDraftTag(receipt.get("draftETag"), ((Number) receipt.get("revision")).longValue());
    }

    private static boolean readableTurnReceipt(String conversation, Map<?, ?> receipt) {
        if (!receipt.keySet().equals(Set.of("digest", "result"))
                || !(receipt.get("result") instanceof Map<?, ?> result)) return false;
        return result.keySet().equals(Set.of("conversationId", "turnId", "attemptId", "state", "version"))
                && conversation.equals(result.get("conversationId"))
                && result.get("turnId") instanceof String turn && turn.matches("[A-Za-z0-9._:-]{1,128}")
                && positiveLongString(result.get("attemptId"))
                // Only a retry admission or an active stop persists an action result.
                && ("accepted".equals(result.get("state")) || "cancelled".equals(result.get("state")))
                && positiveLong(result.get("version"));
    }

    private static boolean readableDraftTag(Object value, long revision) {
        if (!(value instanceof String tag)) return false;
        if (tag.equals(DraftVersionTag.format(revision, null, null))) return true;
        if (!tag.startsWith("\"") || !tag.endsWith("\"") || tag.length() < 2) return false;
        var parts = tag.substring(1, tag.length() - 1).split(":", -1);
        if (parts.length != 3 || !parts[1].isEmpty() && !positiveLongString(parts[1])) return false;
        Long published = parts[1].isEmpty() ? null : Long.valueOf(parts[1]);
        String artifact = parts[2].isEmpty() ? null : parts[2];
        return (published != null || artifact != null) && (artifact == null || hash(artifact))
                && tag.equals(DraftVersionTag.format(revision, published, artifact));
    }

    private static boolean hash(Object value) {
        return value instanceof String text && text.matches("[0-9a-f]{64}");
    }

    static boolean positiveLong(Object value) {
        return (value instanceof Integer || value instanceof Long) && ((Number) value).longValue() > 0;
    }

    private static boolean positiveLongString(Object value) {
        if (!(value instanceof String text)) return false;
        try {
            long number = Long.parseLong(text);
            return number > 0 && Long.toString(number).equals(text);
        } catch (NumberFormatException ignored) {
            return false;
        }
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
