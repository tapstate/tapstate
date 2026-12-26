package io.tapstate.control.core;

import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.PipelineDraft;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Semaphore;

import static io.tapstate.control.core.ConversationState.*;
import static io.tapstate.control.core.ConversationAccess.*;
import static io.tapstate.spi.store.AiConversationStore.*;

/** One committed attempt, independent of the subscriber's socket. Never retries a provider call. */
public final class ConversationWorker {
    private static final Semaphore CAPACITY = new Semaphore(4);
    private final ConversationAccess a;
    private final ConversationTurns.Accepted accepted;
    private final String id;
    private Set<String> sources = Set.of();
    private List<Reference> selections = List.of();
    private List<Reference> answer = List.of();
    private final StringBuilder pending = new StringBuilder();
    private final TextBoundary boundary = new TextBoundary();

    /** Check the entire bounded text emitted so far, including previous flush boundaries. */
    static final class TextBoundary {
        private final StringBuilder visible = new StringBuilder();

        private int published;

        String accept(String delta, boolean end) {
            if (delta.length() > ConversationTurns.ALLOWANCE - visible.length())
                throw AiProviderService.error(ControlError.AI_PROVIDER_OUTPUT_LIMIT);
            visible.append(delta);
            if (sensitive(visible.toString())) throw AiProviderService.error(ControlError.AI_PROVIDER_FAILED);
            // A split URI can expose the password before the terminating @ arrives.
            // Publish only complete tokens until the provider closes this text.
            int limit = visible.length();
            if (!end) {
                while (limit > published && !Character.isWhitespace(visible.charAt(limit - 1))) limit--;
            }
            String safe = visible.substring(published, limit);
            published = limit;
            return safe;
        }
    }
    private long lastFlush;
    private volatile long lastOwnershipCheck;
    private Map<String,Object> outcomeEvent;

    private record Inputs(Question question, long sequence, Basis basis, List<Map<String,Object>> requirements,
                          Map<String,Object> candidate, Map<String,Object> clarification, List<Reference> scope, Set<String> dependencies) {}

    public ConversationWorker(ConversationAccess access, ConversationTurns.Accepted accepted) {
        this.a = access;
        this.accepted = accepted;
        this.id = accepted.conversationId();
    }

    public void launch(ConversationAssistant.Generator generator) {
        if (!CAPACITY.tryAcquire()) {
            fail(ControlError.AI_OVERLOADED);
            return;
        }
        Thread.startVirtualThread(() -> {
            try { execute(generator); }
            catch (TapstateException ex) { fail(ex.code()); }
            catch (RuntimeException ex) { fail(ControlError.AI_PROVIDER_FAILED); }
            finally { CAPACITY.release(); }
        });
    }

    public void fail(io.tapstate.core.common.TapstateErrorCode error) {
        // The original authority may already be gone. Only the fenced reaper can then close the lease.
        try {
            a.write(db -> {
                var h = a.header(db, id);
                var head = a.head(h);
                if (!same(head)) return null;
                var attempt = db.attempt(id, accepted.turnId(), accepted.attemptId()).orElse(null);
                if (attempt != null && attempt.leaseUntil() > System.currentTimeMillis())
                    ConversationTurns.terminate(a, db, h, head, "failed", error);
                return null;
            });
        } catch (TapstateException unavailable) {
            System.getLogger(getClass().getName()).log(System.Logger.Level.WARNING,
                    "Conversation finalization deferred to lease recovery: {0}", unavailable.code().code());
        }
    }

    private boolean same(Head head) {
        Generation g = head.generation();
        return g.active() && accepted.turnId().equals(g.turnId()) && accepted.attemptId().equals(g.attemptId());
    }
    private Attempt owned(Read db, Head head) {
        if (!same(head)) throw changed();
        Attempt attempt = db.attempt(id, accepted.turnId(), accepted.attemptId()).orElseThrow(ConversationState::missing);
        if (attempt.leaseUntil() <= System.currentTimeMillis()) throw changed();
        return attempt;
    }

    private Inputs inputs(Read db, java.util.function.Predicate<Set<String>> visible) {
        var head = a.head(a.header(db, id));
        var run = a.run(owned(db, head));
        if (!"accepted".equals(run.state()) || !run.basis().equals(a.basis(db, head.path()))) throw changed();
        var question = a.question(db.turn(id, accepted.turnId()).orElseThrow(ConversationState::missing));
        var dependencies = new java.util.HashSet<String>();
        var requirements = new ConversationHistory(a).requirements(db, id, head.path(), visible, dependencies::addAll);
        Map<String,Object> candidate = Map.of();
        var proposal = head.path().proposal();
        if ("pending".equals(a.status(db, id, head))) {
            if (!visible.test(proposal.dependencies())) throw changed();
            dependencies.addAll(proposal.dependencies());
            candidate = ConversationReview.candidate(a, db, id, proposal);
        }
        Map<String,Object> clarification = Map.of();
        var scope = question.references();
        String request = question.replyToTurnId();
        if (scope.isEmpty() && !head.path().answer().isEmpty()) {
            request = head.path().clarification();
            scope = head.path().answer();
        }
        if (scope.isEmpty() && request == null && !candidate.isEmpty()) scope = proposal.selections();
        if (request != null) {
            var prior = ConversationClarification.read(a, db, id, request, visible, dependencies);
            clarification = prior.context();
            scope = prior.scope(scope);
        }
        var selected = new java.util.LinkedHashSet<>(scope);
        for (var requirement : requirements) selected.addAll(requirement.references());
        return new Inputs(question, head.lastSeq(), run.basis(),
                requirements.stream().map(ConversationHistory.ResolvedRequirement::modelContext).toList(),
                candidate, clarification, List.copyOf(selected), Set.copyOf(dependencies));
    }

    private void execute(ConversationAssistant.Generator generator) {
        var visible = a.visibility();
        Inputs input = a.read(db -> inputs(db, visible));
        PipelineDraft draft = a.current(input.basis().tag());
        a.write(db -> {
            var head = a.head(a.header(db, id));
            var attempt = owned(db, head);
            var run = a.run(attempt);
            if (!"accepted".equals(run.state()) || run.through() != 0
                    || !input.basis().equals(a.basis(db, head.path()))) throw changed();
            appendStage(db, attempt, run, "started");
            return null;
        });
        var context = a.assistant().authorizedContext(draft, input.requirements(), input.clarification(), input.candidate(), input.scope());
        var dependencies = new java.util.HashSet<>(a.assistant().dependencies(draft, context));
        dependencies.addAll(input.dependencies());
        if (ConversationDependencies.sourceIds(dependencies).size() > 64 || dependencies.size() > 4224) throw AiProviderService.error(ControlError.AI_CONTEXT_TOO_LARGE);
        sources = Set.copyOf(dependencies);
        selections = input.scope();
        Object reason = input.clarification().get("reason");
        if (input.clarification().isEmpty() || "select-tables".equals(reason) || "ambiguous-table".equals(reason)) {
            answer = input.question().references();
        }
        if (!a.visible(sources)) throw missing();
        var historyVisibility = a.visibility();
        var groups = a.read(db -> history(db, input.question(), input.sequence(), historyVisibility));
        a.write(db -> {
            var h = a.header(db, id);
            var head = a.head(h);
            var attempt = owned(db, head);
            if (!"accepted".equals(a.run(attempt).state()) || !input.basis().equals(a.basis(db, head.path()))) throw changed();
            var gen = new Generation(attempt.turn(), attempt.id(), "running");
            var updated = head.progress(head.lastSeq(), head.path(), gen, sources, head.bytes());
            db.update(new Header(id, h.createKey(), h.version(), h.activity(), a.encode(updated)), h.version());
            var original = a.run(attempt);
            var running = new Run(input.basis(), "running", original.through(), sources, "answer", null, original.bytes());
            appendStage(db, attempt, running, "completed");
            return null;
        });
        if (Boolean.TRUE.equals(context.get("scopeSelectionRequired"))) {
            selectTables(input);
            return;
        }
        requireActive();
        lastOwnershipCheck = System.nanoTime();
        try {
            generator.generate(draft, groups, input.question().text(), context, a.locale(), this::checkGeneration, this::emit);
        } catch (AssistantContextSelection.Required selection) {
            selectTables(input);
        }
    }

    private void selectTables(Inputs input) {
        Object origin = input.clarification().getOrDefault("originTurnId", accepted.turnId());
        emit(Map.of("type", "data-status", "data", Map.of("state", "needs-input",
                "reason", "select-tables", "originTurnId", origin)));
        emit(Map.of("type", "finish"));
    }

    private void appendStage(Write db, Attempt attempt, Run run, String state) {
        String data = a.encode(ConversationAssistant.progress("sources", state));
        long sequence = run.through() + 1;
        db.append(id, new Part(attempt.turn(), attempt.id(), sequence, data));
        var updated = new Run(run.basis(), run.state(), sequence, run.dependencies(), run.outcome(), null,
                run.bytes() + data.getBytes(StandardCharsets.UTF_8).length);
        ConversationTurns.checkBudget(a, id, attempt.turn(), attempt.id(), updated);
        db.save(id, new Attempt(attempt.turn(), attempt.id(), ConversationTurns.deadline(), a.encode(updated)));
    }

    static boolean eligible(Run run, Question question, Set<String> sources, java.util.function.Predicate<Set<String>> visible) {
        return "completed".equals(run.state()) && !question.text().isBlank()
                && sources.containsAll(run.dependencies()) && (run.dependencies().isEmpty() || visible.test(run.dependencies()))
                && ("answer".equals(run.outcome()) || "proposal".equals(run.outcome()));
    }

    List<List<Map<String,String>>> history(Read db, Question question, long sequence,
            java.util.function.Predicate<Set<String>> visible) {
        var groups = new ArrayList<List<Map<String,String>>>();
        String tip = question.parent();
        // This is the largest wire envelope, not a count of messages. Only charge a lower
        // bound here. The provider serializes the final payload with its actual protocol.
        int remaining = 512 * 1024;
        pages: while (tip != null) {
            var batch = ConversationHistory.branch(a, db, id, tip, sequence, 64);
            if (batch.isEmpty()) throw changed();
            var runs = a.runs(db, batch.stream().map(ConversationHistory.Row::ref).toList());
            var eligible = historyPreload(batch, runs, question.path().historyFloor(), visible);
            var parts = db.initialParts(eligible, 2049);
            for (var row : batch) {
                var q = row.question();
                if (row.turn().seq() < question.path().historyFloor()) break pages;
                var run = runs.get(row.ref());
                if (!eligible.contains(row.ref()) && eligible(run, q, sources, visible)) break;
                tip = q.parent();
                sequence = row.turn().seq();
                if (!eligible.contains(row.ref())) continue;
                String reply = historyReply(row, run, parts.getOrDefault(row.ref(), List.of()));
                if (reply.isEmpty() || sensitive(reply) || sensitive(q.text())) continue;
                remaining -= q.text().length() + reply.length() + 16;
                if (remaining < 0) break pages;
                groups.add(List.of(Map.of("role", "user", "content", q.text()),
                        Map.of("role", "assistant", "content", reply)));
            }
        }
        Collections.reverse(groups);
        return groups;
    }

    private List<Ref> historyPreload(List<ConversationHistory.Row> batch, Map<Ref,Run> runs, long floor,
                                     java.util.function.Predicate<Set<String>> visible) {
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

    private String historyReply(ConversationHistory.Row row, Run run, List<Part> parts) {
        var reply = new StringBuilder();
        long next = 1;
        for (var part : parts) {
            if (part.seq() != next++ || !part.turn().equals(row.ref().turn())
                    || !part.attempt().equals(row.ref().attempt())) throw changed();
            var frame = a.fields(part.data());
            if ("text-delta".equals(frame.get("type"))) reply.append(frame.get("delta"));
        }
        if (next != run.through() + 1) throw changed();
        return reply.toString();
    }

    private void emit(Map<String,Object> event) {
        String type = (String) event.get("type");
        if ("text-delta".equals(type)) {
            pending.append(event.get("delta"));
            if (pending.length() < 1024 && System.nanoTime() - lastFlush < 250_000_000L) return;
        }
        if (!pending.isEmpty() || "text-end".equals(type)) {
            String text = boundary.accept(pending.toString(), "text-end".equals(type));
            if (!text.isEmpty()) writePart(Map.of("type","text-delta","delta",text));
            pending.setLength(0);
            lastFlush = System.nanoTime();
        }
        if ("data-proposal".equals(type) || "data-status".equals(type)) {
            if (outcomeEvent != null) throw invalid();
            // Proposals are derived from checked Wizard structures. Their rendered diff is not prose.
            if ("data-status".equals(type) && sensitive(a.encode(event))) throw invalid();
            outcomeEvent = event;
        } else if (!"text-delta".equals(type)) {
            writePart(event);
        }
    }

    private String intent(Map<String,Object> data) {
        Object changes = ConversationCodec.object(data.get("diff")).get("changes");
        if (!(changes instanceof List<?> entries) || entries.isEmpty()) return null;
        var paths = entries.stream().map(ConversationCodec::object).map(m -> m.get("path")).toList();
        String key = paths.contains("wizard.related") ? "relationships" :
                paths.contains("wizard.transforms") ? "fields" : "model";
        try {
            return java.util.ResourceBundle.getBundle("BuilderTitles", a.locale(),
                    java.util.ResourceBundle.Control.getNoFallbackControl(java.util.ResourceBundle.Control.FORMAT_PROPERTIES))
                    .getString(key);
        } catch (java.util.MissingResourceException unavailable) {
            return null;
        }
    }

    // Published chunks already check the lease and permissions transactionally. Only silent
    // periods need a separate read, including a provider sending fragments of a single word.
    private void checkGeneration() {
        a.guard().run();
        if (System.nanoTime() - lastOwnershipCheck < java.util.concurrent.TimeUnit.SECONDS.toNanos(1)) return;
        a.read(db -> owned(db, a.head(a.header(db, id))));
        if (!a.visible(sources)) throw missing();
        lastOwnershipCheck = System.nanoTime();
    }

    private void requireActive() {
        a.guard().run();
        if (!a.visible(sources)) throw missing();
    }

    private void writePart(Map<String,Object> event) {
        a.write(this::requireActive, db -> {
            var h = a.header(db, id);
            var head = a.head(h);
            var current = owned(db, head);
            var run = a.run(current);
            if (!"running".equals(run.state())) throw changed();
            boolean finish = "finish".equals(event.get("type"));
            if (finish && outcomeEvent == null) {
                if (!answer.isEmpty()) {
                    head = head.progress(head.lastSeq(), head.path().answered(answer),
                            head.generation(), head.dependencies(), head.bytes());
                }
                ConversationTurns.terminate(a, db, h, head, "completed", null);
                return null;
            }
            long seq = run.through() + 1;
            var outcome = run.outcome();
            var data = new LinkedHashMap<>(finish ? outcomeEvent : event);
            String type = (String) data.get("type");
            if ("data-proposal".equals(type)) {
                var proposal = new Proposal(uuid(), current.turn(), current.id(), seq,
                        ((Number)ConversationCodec.object(data.get("data")).get("baseRevision")).longValue(),
                        run.basis(), sources, selections);
                data.put("proposalId", proposal.id());
                head = head.progress(head.lastSeq(), head.path().result(proposal, false), head.generation(), sources, head.bytes());
                var named = head.nameIntent(intent(ConversationCodec.object(data.get("data"))));
                if (named != head) {
                    data.put("titleChanged", true);
                    data.put("version", h.version() + 1);
                    head = named;
                }
                outcome = "proposal";
            } else if ("data-status".equals(type)) {
                outcome = "input_required";
            } else if (!Set.of("text-start", "text-end", "text-delta", "data-progress").contains(type)) throw invalid();
            String encoded = a.encode(data);
            long bytes = run.bytes() + encoded.getBytes(StandardCharsets.UTF_8).length;
            if (bytes > ConversationTurns.ALLOWANCE || seq > 2048)
                throw AiProviderService.error(ControlError.AI_PROVIDER_OUTPUT_LIMIT);
            db.append(id, new Part(current.turn(), current.id(), seq, encoded));
            var updated = new Run(run.basis(), "running", seq, sources, outcome, null, bytes);
            ConversationTurns.checkBudget(a, id, current.turn(), current.id(), updated);
            db.save(id, new Attempt(current.turn(), current.id(), ConversationTurns.deadline(), a.encode(updated)));
            if (finish) ConversationTurns.terminate(a, db, h, head, "completed", null);
            return null;
        });
        lastOwnershipCheck = System.nanoTime();
    }
}
