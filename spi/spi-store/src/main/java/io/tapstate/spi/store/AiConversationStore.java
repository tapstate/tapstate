package io.tapstate.spi.store;

import java.util.List;
import java.util.Optional;
import java.util.function.Function;

/**
 * Private Wizard conversations. A snapshot is confined to one verified actor,
 * workspace and live draft incarnation. A callback may be retried and must
 * never perform network calls, dispatch work or emit externally visible events.
 */
public interface AiConversationStore {
    record Scope(String workspace, String account, String pipelineId) {}
    record Header(String id, String createKey, long version, long activity, String data) {}
    record Turn(String id, long seq, String clientKey, String data) {}
    record Attempt(String turn, String id, long leaseUntil, String data) {}
    record Ref(String conversation, String turn, String attempt) {}
    record Part(String turn, String attempt, long seq, String data) {}

    /** The local identity must originate in an immutable installation receipt. */
    Optional<String> localAccount(String subject);

    interface Read {
        PipelineDraftSummary draft();
        String epoch();
        /** Bind authorized sources to their creation, or a conservative legacy configuration version. */
        java.util.Map<String,String> sourceProofs(java.util.Set<String> sourceIds);
        String seal(String purpose, String data);
        String unseal(String purpose, String value);
        List<Header> list(long beforeActivity, String beforeId, int limit);
        Optional<Header> header(String id);
        Optional<Header> created(String key);
        /** Same scope as header, including tombstones with no private payload for idempotent deletion. */
        Optional<Header> deletionTarget(String id);
        Optional<Turn> submitted(String conversation, String key);
        Optional<Turn> turn(String conversation, String id);
        List<Turn> turns(String conversation, long before, int limit);
        List<Turn> byIds(String conversation, List<String> ids);
        java.util.Map<Ref, Attempt> attempts(List<Ref> refs);
        java.util.Map<Ref, List<Part>> initialParts(List<Ref> refs, int through);
        Optional<Attempt> attempt(String conversation, String turn, String id);
        List<Part> parts(String conversation, String turn, String attempt, long after, long through, int limit);
        Optional<String> receipt(String conversation, String key);
    }

    /** Full quota charge for an action receipt, including its bounded storage envelope. */
    static long receiptBytes(String key, String receipt) {
        return 512L + key.length() + receipt.getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
    }

    interface Write extends Read {
        void create(Header header);
        void update(Header header, long previousVersion);
        void delete(Header header);
        void append(String conversation, Turn turn);
        void select(String conversation, Turn turn);
        void save(String conversation, Attempt attempt);
        void append(String conversation, Part part);
        /** Persist and charge the receipt once; callers must not reserve its bytes separately. */
        void recordReceipt(String conversation, String key, String receipt);
        void reserve(String conversation, int attempts, long bytes);
        PipelineDraftMutation replaceDraft(PipelineDraft draft);
    }

    record Expired(Header header, Attempt attempt) {}
    record Interruption(Header header, Attempt attempt, Part terminal, long releaseBytes) {}

    /** Fenced housekeeping only. The callback is pure and may be retried. */
    boolean maintain(long now, Function<Expired, Interruption> interrupt);

    <T> T read(Scope scope, Function<Read, T> action);
    /** Recheck the captured principal and dependencies before each transaction attempt and before commit.
     * This separate read-only guard never dispatches a model or initiates a business mutation. */
    <T> T write(Scope scope, Runnable requireActive, Function<Write, T> action);
    <T> T create(Scope scope, Runnable requireActive, Function<Write, T> action);
}
