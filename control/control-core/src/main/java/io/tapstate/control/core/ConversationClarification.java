package io.tapstate.control.core;

import io.tapstate.spi.store.AiConversationStore.Read;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.tapstate.control.core.ConversationState.*;
import static io.tapstate.control.core.ConversationCodec.object;

/** Reconstructs the visible question from the selected attempt. No browser-supplied history or tool frames. */
public record ConversationClarification(Map<String,Object> context, List<Reference> choices, List<Reference> companions) {
    private static final String UNRESOLVED_TABLES = "unresolvedTables";
    private static final String CHOICES_FIELD = "choices";

    static ConversationClarification read(ConversationAccess a, Read db, String id, String turn,
                                          java.util.function.Predicate<Set<String>> visible, Set<String> dependencies) {
        var original = a.question(db.turn(id, turn).orElseThrow(ConversationState::missing));
        var run = a.run(db, id, turn, original.selected());
        if (!visible.test(run.dependencies()) || !"completed".equals(run.state())
                || !"input_required".equals(run.outcome()) || run.through() < 2 || run.through() > ConversationTurns.MAX_PARTS) throw changed();
        dependencies.addAll(run.dependencies());
        var prompt = readPrompt(a, db, id, turn, original.selected(), run.through());
        var feedback = prompt.feedback();
        var fields = new LinkedHashMap<String,Object>();
        fields.put("turnId", turn);
        fields.put("attemptId", original.selected());
        fields.put("text", original.text());
        String origin = feedback.get("originTurnId") instanceof String key ? key : turn;
        fields.put("originTurnId", origin);
        if (!turn.equals(origin)) {
            var goal = a.question(db.turn(id, origin).orElseThrow(ConversationState::missing));
            fields.put("originalRequest", goal.text());
        }
        // Keep the complete explanation in the transcript. Structured choices still work without oversized prose.
        if (!prompt.text().isEmpty() && prompt.text().length() <= 24_000) fields.put("assistantQuestion", prompt.text());
        for (String key : List.of("reason", CHOICES_FIELD, "diagnostics", UNRESOLVED_TABLES)) {
            if (feedback.containsKey(key)) fields.put(key, feedback.get(key));
        }
        return new ConversationClarification(Map.copyOf(fields), refs(feedback.get(CHOICES_FIELD)), refs(feedback.get("companionTables")));
    }

    private record Prompt(String text, Map<String,Object> feedback) {}

    private static Prompt readPrompt(ConversationAccess a, Read db, String id, String turn, String attempt, long through) {
        var question = new StringBuilder();
        Map<String,Object> feedback = Map.of();
        long sequence = 0;
        for (var part : db.parts(id, turn, attempt, 0, through, ConversationTurns.MAX_PARTS)) {
            if (part.seq() != ++sequence || !turn.equals(part.turn()) || !attempt.equals(part.attempt()))
                throw changed();
            var frame = a.json().readPart(part);
            if ("text-delta".equals(frame.get("type"))) question.append(text(frame.get("delta")));
            if ("data-status".equals(frame.get("type"))) feedback = object(frame.get("data"));
        }
        if (sequence != through || !"needs-input".equals(feedback.get("state"))) throw changed();
        String explanation = question.toString();
        if (sensitive(explanation)) throw invalid();
        return new Prompt(explanation, feedback);
    }

    private static String text(Object value) { return value instanceof String s ? s : ""; }

    private static List<Reference> refs(Object raw) {
        if (raw == null) return List.of();
        if (!(raw instanceof List<?> values)) throw invalid();
        return values.stream().map(ConversationCodec::object)
                .map(item -> new Reference(text(item.get("sourceId")), text(item.get("table")))).toList();
    }

    public static List<Reference> inventory(Map<String,Object> clarification, List<Reference> selected) {
        var available = new LinkedHashSet<>(selected);
        available.addAll(refs(clarification.get(UNRESOLVED_TABLES)));
        var choices = refs(clarification.get(CHOICES_FIELD));
        if (selected.stream().noneMatch(choices::contains)) available.addAll(choices);
        return List.copyOf(available);
    }

    /** A rejected candidate does not settle outstanding choices or authorize extra tables. */
    public static void retainInputs(Map<String,Object> feedback, Map<String,Object> prior, Object references) {
        var selected = refs(references);
        if (!selected.isEmpty()) feedback.put("companionTables", references);
        var unresolved = new LinkedHashSet<>(inventory(prior, selected));
        unresolved.removeAll(selected);
        if (!unresolved.isEmpty()) feedback.put(UNRESOLVED_TABLES, unresolved.stream()
                .map(ref -> Map.of("sourceId", ref.sourceId(), "table", ref.table())).toList());
    }

    List<Reference> scope(List<Reference> selected) {
        if (!choices.isEmpty() && !selected.isEmpty()
                && (selected.size() != 1 || !choices.contains(selected.getFirst()))) throw changed();
        var scope = new LinkedHashSet<>(selected);
        scope.addAll(companions);
        return List.copyOf(scope);
    }
}
