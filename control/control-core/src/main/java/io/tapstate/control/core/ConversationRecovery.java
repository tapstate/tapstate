package io.tapstate.control.core;

import java.util.Map;
import java.util.function.BooleanSupplier;
import static io.tapstate.control.core.ConversationState.*;
import static io.tapstate.spi.store.AiConversationStore.*;

/** Recover expired workers without resuming provider calls or draft changes. */
public final class ConversationRecovery {
    private ConversationRecovery() {}

    public static void sweep(PipelineDraftService drafts, ConversationCodec json, BooleanSupplier stopped) {
        drafts.conversations().ifPresent(store -> {
            long now = System.currentTimeMillis();
            for (int i = 0; i < 16 && !stopped.getAsBoolean(); i++) {
                if (!store.maintain(now, expired -> interrupt(json, expired, now))) break;
            }
        });
    }

    static Interruption interrupt(ConversationCodec json, Expired expired, long now) {
        Header h = expired.header();
        Head head = json.readHead(h);
        Attempt old = expired.attempt();
        Run run = json.readRun(old);
        var active = head.generation();
        if (old.leaseUntil() <= 0 || old.leaseUntil() > now) throw changed();
        // Both records came from the same transaction. A different active generation
        // cannot be explained by a concurrent writer advancing the conversation.
        if (!active.active() || !old.turn().equals(active.turnId()) || !old.id().equals(active.attemptId())
                || !run.state().equals(active.state())) throw ConversationCodec.unreadable(h.id(), null);
        long end = run.through() + 1;
        String terminal = json.writeValueAsString(Map.of("type", "finish", "state", "interrupted"));
        var result = new Run(run.basis(), "interrupted", end, run.dependencies(), null, null, run.bytes());
        String encoded = json.writeValueAsString(result);
        long retained = run.bytes() + ConversationTurns.bytes(terminal) + ConversationTurns.bytes(encoded);
        if (retained > ConversationTurns.ALLOWANCE) throw ConversationCodec.unreadable(old.turn() + "/" + old.id(), null);
        var next = head.progress(head.lastSeq(), head.path(), new Generation(old.turn(), old.id(), "interrupted"),
                run.dependencies(), head.bytes() + retained);
        return new Interruption(new Header(h.id(), h.createKey(), h.version() + 1, now, json.writeValueAsString(next)),
                new Attempt(old.turn(), old.id(), 0, encoded),
                new Part(old.turn(), old.id(), end, terminal),
                ConversationTurns.ALLOWANCE - retained);
    }
}
