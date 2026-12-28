package io.tapstate.control.core;

import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.PipelineDraft;

import java.nio.charset.StandardCharsets;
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
    private String generationConnections;
    private Map<String,Object> generationContext;
    private Map<String, SourceSchemaQueryService.DiscoveryBinding> generationDiscovery;
    private List<Reference> selections = List.of();
    private List<Reference> answer = List.of();
    private final StringBuilder pendingText = new StringBuilder();
    private final TextBoundary boundary = new TextBoundary();

    /** Check the entire bounded text emitted so far, including previous flush boundaries. */
    static final class TextBoundary {
        private final StringBuilder visible = new StringBuilder();

        private int published;

        String accept(String delta, boolean end) {
            if (delta.length() > ConversationTurns.ALLOWANCE - visible.length())
                throw AiProviderService.error(ControlError.AI_ATTEMPT_STORAGE_LIMIT);
            visible.append(delta);
            if (sensitive(visible.toString())) throw AiProviderService.error(ControlError.AI_PROVIDER_FAILED);
            // Keep URI tokens intact: Unicode punctuation may belong to an unfinished authority.
            int limit = end ? visible.length() : published;
            boolean uri = false;
            for (int i = published; !end && i < visible.length(); i++) {
                char c = visible.charAt(i);
                if (Character.isWhitespace(c)) {
                    uri = false;
                    limit = i + 1;
                } else if (i >= 2 && c == '/' && visible.charAt(i - 1) == '/' && visible.charAt(i - 2) == ':') {
                    uri = true;
                } else if (!uri && (c == '\u3002' || c == '\uff01' || c == '\uff1f')) {
                    limit = i + 1;
                }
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
                          Map<String,Object> candidate, Map<String,Object> clarification, List<Reference> scope,
                          Set<String> dependencies, Proposal pending) {}

    public ConversationWorker(ConversationAccess access, ConversationTurns.Accepted accepted) {
        this.a = access;
        this.accepted = accepted;
        this.id = accepted.conversationId();
    }

    public void launch(ConversationAssistant.Generator generator) {
        if (!CAPACITY.tryAcquire()) {
            fail(AiProviderService.error(ControlError.AI_OVERLOADED));
            return;
        }
        Thread.startVirtualThread(() -> {
            try { execute(generator); }
            catch (TapstateException ex) { fail(ex); }
            catch (RuntimeException ex) { fail(new TapstateException(ControlError.AI_PROVIDER_FAILED, Map.of(), ex)); }
            finally { CAPACITY.release(); }
        });
    }

    public void fail(TapstateException error) {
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
        var proposal = head.path().proposal();
        String status = a.status(db, id, head);
        Map<String,Object> clarification = Map.of();
        var scope = question.references();
        String request = question.replyToTurnId();
        boolean answered = scope.isEmpty() && !head.path().answer().isEmpty();
        if (answered) {
            request = head.path().clarification();
            scope = head.path().answer();
        }
        // Rejecting the proposed Wizard or changing a requirement does not undo the author's
        // table choices. Revalidate those independently until the saved Wizard takes over.
        if (request == null && proposal != null && !"applied".equals(status)) {
            var retained = new java.util.LinkedHashSet<>(proposal.selections());
            retained.addAll(scope);
            scope = List.copyOf(retained);
        }
        if (request != null) {
            var prior = ConversationClarification.read(a, db, id, request, visible, dependencies);
            clarification = prior.context();
            // A completed answer already includes the chosen table and its companions.
            // Reauthorize its prompt, but do not treat the expanded scope as a new choice.
            if (!answered) scope = prior.scope(scope);
        }
        // A new table after a text reply extends the branch. It does not answer the old prompt again.
        if (request == null) scope = head.path().withSelections(scope);
        var selected = new java.util.LinkedHashSet<>(scope);
        Map<String,Object> candidate = Map.of();
        Proposal pending = null;
        if (proposal != null && "pending".equals(status)) {
            if (!visible.test(proposal.dependencies())) throw changed();
            dependencies.addAll(proposal.dependencies());
            candidate = ConversationReview.candidate(a, db, id, proposal);
            pending = proposal;
            // Keep explicit choices used by the working Wizard. Discovery alone
            // cannot confirm a same-named table.
            if (request == null && !candidate.isEmpty()) {
                selected.addAll(a.assistant().selectedInputs(candidate, proposal.selections()));
            }
        }
        for (var requirement : requirements) selected.addAll(requirement.references());
        return new Inputs(question, head.lastSeq(), run.basis(),
                requirements.stream().map(ConversationHistory.ResolvedRequirement::modelContext).toList(),
                candidate, clarification, List.copyOf(selected), Set.copyOf(dependencies), pending);
    }

    private boolean exceedsComparisonBudget(List<?> rows) {
        for (var row : rows) {
            var columns = ConversationCodec.object(row);
            if (columns.get("before") instanceof List<?> before && before.size() > 100
                    || columns.get("after") instanceof List<?> after && after.size() > 100) return true;
        }
        return a.encode(rows).getBytes(StandardCharsets.UTF_8).length > 16 * 1024;
    }

    private void execute(ConversationAssistant.Generator generator) {
        var visible = a.visibility();
        Inputs input = a.read(db -> inputs(db, visible));
        PipelineDraft draft = a.current(input.basis().tag());
        var pending = input.pending();
        var priorBinding = a.write(db -> {
            var head = a.head(a.header(db, id));
            var attempt = owned(db, head);
            var run = a.run(attempt);
            if (!"accepted".equals(run.state()) || run.through() != 0
                    || !input.basis().equals(a.basis(db, head.path()))) throw changed();
            appendStage(db, attempt, run, "started");
            return pending == null ? null : visible.connectionDigest(pending.dependencies(), a, db);
        });
        var discovery = new SourceSchemaQueryService.DiscoveryRead(pending == null ? Map.of() : pending.discovery());
        var context = a.assistant().authorizedContext(draft, input.requirements(), input.clarification(),
                input.candidate(), input.scope(), discovery);
        // Select the catalog once, before authorizing history or publishing any model output.
        if (!Boolean.TRUE.equals(context.get("scopeSelectionRequired"))) {
            if (pending != null) {
                // Reuse the exact inventory going to the generator. A stale rename can still compile.
                var prior = a.assistant().workingProjection(draft, input.candidate(), context);
                ConversationReview.checkEvidence(a, pending, prior, context, priorBinding);
            }
            context = generator.reducedContext(input.question().text(), context).orElse(context);
        }
        sources = dependencies(input, draft, context);
        selections = input.scope();
        Object reason = input.clarification().get("reason");
        if (input.clarification().isEmpty() || input.clarification().containsKey("diagnostics")
                || "select-tables".equals(reason) || "ambiguous-table".equals(reason)) {
            // The resolved scope includes companion choices from an earlier correction.
            // Retain them only after an explicit author selection has completed.
            answer = input.question().references().isEmpty() ? List.of() : input.scope();
        }
        var historyVisibility = a.visibility();
        if (!historyVisibility.checkedAgainst(visible).test(sources)) throw missing();
        generationContext = context;
        generationDiscovery = discovery.usedBy(ConversationDependencies.sourceIds(sources));
        var groups = a.read(db -> history(db, input.question(), input.sequence(), historyVisibility));
        generationConnections = a.write(db -> {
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
            if (pending != null && !priorBinding.equals(visible.connectionDigest(pending.dependencies(), a, db))) throw changed();
            return visible.connectionDigest(sources, a, db);
        });
        if (Boolean.TRUE.equals(context.get("scopeSelectionRequired"))) {
            selectTables(input);
            return;
        }
        requireActive();
        lastOwnershipCheck = System.nanoTime();
        generator.generate(draft, groups, input.question().text(), context, a.locale(), this::checkGeneration, this::emit);
    }

    private Set<String> dependencies(Inputs input, PipelineDraft draft, Map<String, Object> context) {
        var dependencies = new java.util.HashSet<>(a.assistant().dependencies(draft, context));
        dependencies.addAll(input.dependencies());
        if (ConversationDependencies.sourceIds(dependencies).size() > 64 || dependencies.size() > 4224) throw AiProviderService.error(ControlError.AI_CONTEXT_TOO_LARGE);
        return Set.copyOf(dependencies);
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
        return ConversationHistoryContext.eligible(run, question, sources, visible);
    }

    List<List<Map<String,String>>> history(Read db, Question question, long sequence,
            java.util.function.Predicate<Set<String>> visible) {
        return new ConversationHistoryContext(a, id, sources, question, sequence, visible).load(db);
    }

    private void emit(Map<String,Object> event) {
        String type = (String) event.get("type");
        if ("text-delta".equals(type)) {
            pendingText.append(event.get("delta"));
            if (pendingText.length() < 1024 && System.nanoTime() - lastFlush < 250_000_000L) return;
        }
        flushText("text-end".equals(type));
        if ("data-proposal".equals(type) || "data-status".equals(type)) {
            retainOutcome(event, type);
        } else if (!"text-delta".equals(type)) {
            writePart(event);
        }
    }

    private void flushText(boolean end) {
        if (pendingText.isEmpty() && !end) return;
        String text = boundary.accept(pendingText.toString(), end);
        if (!text.isEmpty()) writePart(Map.of("type", "text-delta", "delta", text));
        pendingText.setLength(0);
        lastFlush = System.nanoTime();
    }

    private void retainOutcome(Map<String,Object> event, String type) {
        if (outcomeEvent != null) throw invalid();
        // Proposals are derived from checked Wizard structures. Their rendered diff is not prose.
        if ("data-status".equals(type) && sensitive(a.encode(event))) throw invalid();
        outcomeEvent = event;
    }

    private String intent(Map<String,Object> data) {
        Object changes = ConversationCodec.object(data.get("diff")).get("changes");
        if (!(changes instanceof List<?> entries) || entries.isEmpty()) return null;
        var paths = entries.stream().map(ConversationCodec::object).map(m -> m.get("path")).toList();
        String key = "model";
        if (paths.contains("wizard.related")) key = "relationships";
        else if (paths.contains("wizard.transforms")) key = "fields";
        try {
            return java.util.ResourceBundle.getBundle("BuilderTitles", a.locale(),
                    java.util.ResourceBundle.Control.getNoFallbackControl(java.util.ResourceBundle.Control.FORMAT_PROPERTIES))
                    .getString(key);
        } catch (java.util.MissingResourceException unavailable) {
            return null;
        }
    }

    // Silent providers can outlive a lease. Poll cheaply and renew only near expiry,
    // under the same ownership and visibility checks as a published chunk.
    void checkGeneration() {
        a.guard().run();
        if (System.nanoTime() - lastOwnershipCheck < java.util.concurrent.TimeUnit.SECONDS.toNanos(1)) return;
        var attempt = a.read(db -> owned(db, a.head(a.header(db, id))));
        if (!a.visible(sources)) throw missing();
        if (attempt.leaseUntil() - System.currentTimeMillis() <= ConversationTurns.LEASE_MS / 3) {
            a.write(this::requireActive, db -> {
                var current = owned(db, a.head(a.header(db, id)));
                db.save(id, new Attempt(current.turn(), current.id(), ConversationTurns.deadline(), current.data()));
                return null;
            });
        }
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
                completeAnswer(db, h, head);
            } else {
                persistEvent(db, h, head, current, run, event, finish);
            }
            return null;
        });
        lastOwnershipCheck = System.nanoTime();
    }

    private void completeAnswer(Write db, Header header, Head head) {
        if (!answer.isEmpty()) {
            head = head.progress(head.lastSeq(), head.path().answered(answer),
                    head.generation(), head.dependencies(), head.bytes());
        }
        ConversationTurns.terminate(a, db, header, head, "completed", null);
    }

    private void persistEvent(Write db, Header header, Head head, Attempt current, Run run,
                              Map<String,Object> event, boolean finish) {
        long seq = run.through() + 1;
        var outcome = run.outcome();
        var data = new LinkedHashMap<>(finish ? outcomeEvent : event);
        String type = (String) data.get("type");
        if ("data-proposal".equals(type)) {
            var candidate = ConversationCodec.object(data.get("data"));
            var proposal = new Proposal(uuid(), current.turn(), current.id(), seq,
                    ((Number) candidate.get("baseRevision")).longValue(), run.basis(), sources, selections,
                    ConversationDependencies.proposalDigest(generationConnections, candidate,
                            a.assistant().inputEvidence(candidate, generationContext), a), generationDiscovery);
            // Bind all verified outputs above. Only the optional transcript comparison has a display budget.
            var fields = candidate.get("outputFields");
            if (fields instanceof List<?> rows && exceedsComparisonBudget(rows)) {
                var summary = new LinkedHashMap<>(candidate);
                summary.remove("outputFields");
                data.put("data", summary);
            }
            data.put("proposalId", proposal.id());
            head = head.progress(head.lastSeq(), head.path().result(proposal, false), head.generation(), sources, head.bytes());
            var named = head.nameIntent(intent(candidate));
            if (named != head) {
                data.put("titleChanged", true);
                data.put("version", header.version() + 1);
                head = named;
            }
            outcome = "proposal";
        } else if ("data-status".equals(type)) {
            outcome = "input_required";
        } else if (!Set.of("text-start", "text-end", "text-delta", "data-progress").contains(type)) throw invalid();
        String encoded = a.encode(data);
        long bytes = run.bytes() + encoded.getBytes(StandardCharsets.UTF_8).length;
        if (bytes > ConversationTurns.ALLOWANCE || seq >= ConversationTurns.MAX_PARTS)
            throw AiProviderService.error(ControlError.AI_ATTEMPT_STORAGE_LIMIT);
        db.append(id, new Part(current.turn(), current.id(), seq, encoded));
        var updated = new Run(run.basis(), "running", seq, sources, outcome, null, bytes);
        ConversationTurns.checkBudget(a, id, current.turn(), current.id(), updated);
        db.save(id, new Attempt(current.turn(), current.id(), ConversationTurns.deadline(), a.encode(updated)));
        if (finish) ConversationTurns.terminate(a, db, header, head, "completed", null);
    }
}
