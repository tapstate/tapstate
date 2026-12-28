package io.tapstate.control.core;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

import static io.tapstate.control.core.ConversationState.*;
import static io.tapstate.spi.store.AiConversationStore.*;

/** Selects and assembles the bounded, authorized history for one provider call. */
final class ConversationHistoryContext {
    // Ineligible attempts cost reads even when they contribute no text to the provider request.
    private int remainingTurnReads = 4;
    private final ConversationAccess access;
    private final String conversationId;
    private final Set<String> sources;
    private final Predicate<Set<String>> visible;
    private final long floor;
    private final List<List<Map<String,String>>> groups = new ArrayList<>();
    private String tip;
    private long sequence;
    // This is the largest wire envelope, not a count of messages. Only charge a lower
    // bound here. The provider serializes the final payload with its actual protocol.
    private int remaining = 512 * 1024;

    ConversationHistoryContext(ConversationAccess access, String conversationId, Set<String> sources,
                               Question question, long sequence, Predicate<Set<String>> visible) {
        this.access = access;
        this.conversationId = conversationId;
        this.sources = sources;
        this.visible = visible;
        this.floor = question.path().historyFloor();
        this.tip = question.parent();
        this.sequence = sequence;
    }

    List<List<Map<String,String>>> load(Read db) {
        boolean more = true;
        while (more && tip != null && remainingTurnReads > 0) {
            // A jump over superseded turns can cost both a range query and a point lookup.
            var batch = ConversationHistory.branch(access, db, conversationId, tip, sequence, 64, this::takeRead);
            if (batch.isEmpty()) break;
            var runs = access.runs(db, batch.stream().map(ConversationHistory.Row::ref).toList());
            var selected = preload(batch, runs);
            var parts = db.initialParts(selected, ConversationTurns.MAX_PARTS);
            more = appendPage(batch, runs, selected, parts);
        }
        Collections.reverse(groups);
        return groups;
    }

    private boolean takeRead() {
        if (remainingTurnReads == 0) return false;
        remainingTurnReads--;
        return true;
    }

    static boolean eligible(Run run, Question question, Set<String> sources, Predicate<Set<String>> visible) {
        return "completed".equals(run.state()) && !"rejected".equals(run.disposition()) && !question.text().isBlank()
                && sources.containsAll(run.dependencies()) && (run.dependencies().isEmpty() || visible.test(run.dependencies()))
                && ("answer".equals(run.outcome()) || "proposal".equals(run.outcome()));
    }

    private List<Ref> preload(List<ConversationHistory.Row> batch, Map<Ref,Run> runs) {
        var selected = new ArrayList<Ref>();
        long fetched = 0;
        for (var row : batch) {
            if (row.turn().seq() < floor) break;
            var run = runs.get(row.ref());
            if (!eligible(run, row.question(), sources, visible)) continue;
            if (!selected.isEmpty() && fetched + run.bytes() > 1024 * 1024) break;
            selected.add(row.ref());
            fetched += run.bytes();
        }
        return selected;
    }

    private boolean appendPage(List<ConversationHistory.Row> batch, Map<Ref,Run> runs,
                               List<Ref> selected, Map<Ref,List<Part>> parts) {
        for (var row : batch) {
            var question = row.question();
            if (row.turn().seq() < floor) return false;
            var run = runs.get(row.ref());
            // Retry a bounded preload from the same cursor before advancing past an eligible row.
            if (!selected.contains(row.ref()) && eligible(run, question, sources, visible)) break;
            tip = question.parent();
            sequence = row.turn().seq();
            if (!selected.contains(row.ref())) continue;
            if (!appendPair(row, run, parts.getOrDefault(row.ref(), List.of()))) return false;
        }
        return true;
    }

    private boolean appendPair(ConversationHistory.Row row, Run run, List<Part> parts) {
        String reply = reply(row, run, parts);
        String question = row.question().text();
        if (reply.isEmpty() || sensitive(reply) || sensitive(question)) return true;
        remaining -= question.length() + reply.length() + 16;
        if (remaining < 0) return false;
        groups.add(List.of(Map.of("role", "user", "content", question),
                Map.of("role", "assistant", "content", reply)));
        return true;
    }

    private String reply(ConversationHistory.Row row, Run run, List<Part> parts) {
        var reply = new StringBuilder();
        long next = 1;
        for (var part : parts) {
            if (part.seq() != next++ || !part.turn().equals(row.ref().turn())
                    || !part.attempt().equals(row.ref().attempt())) throw ConversationHistory.unreadableSequence(row.ref());
            var frame = access.json().readPart(part);
            if ("text-delta".equals(frame.get("type"))) reply.append(frame.get("delta"));
        }
        if (next != run.through() + 1) throw ConversationHistory.unreadableSequence(row.ref());
        return reply.toString();
    }
}
