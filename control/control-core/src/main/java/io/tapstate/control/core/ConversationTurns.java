package io.tapstate.control.core;

import io.tapstate.core.common.TapstateException;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

import static io.tapstate.control.core.ConversationState.*;
import static io.tapstate.control.core.ConversationAccess.*;
import static io.tapstate.spi.store.AiConversationStore.*;

/** Admission and explicit user actions. Dispatch is separate and only follows a committed admission. */
public final class ConversationTurns {
    static final long LEASE_MS = 90_000;
    static final int MAX_PARTS = 2049; // Includes the terminal event.
    static final long ALLOWANCE = 1024L * 1024;
    private final ConversationAccess access;

    public ConversationTurns(ConversationAccess access) { this.access = access; }

    public record Decision(String type, String sourceTurnId, String attemptId, String requirementId) {}
    public record Submit(String clientTurnId, long expectedVersion, String branchId, String capability, long revision,
                  String draftETag, String text, String parentTurnId, String editedTurnId, String inputFormat,
                  String replyToTurnId, Decision decision, List<Reference> references) {
        public Submit {
            if (references == null) references = List.of();
            if (references.size() > 40 || references.stream().anyMatch(java.util.Objects::isNull)
                    || references.stream().distinct().count() != references.size()
                    || references.stream().map(Reference::sourceId).distinct().count() > 3
                    || !references.isEmpty() && (text == null || text.length()
                    + references.stream().mapToInt(Reference::length).sum() > 24_000)) throw invalid();
        }
    }
    public record Action(String actionKey, String expectedAttempt, long expectedVersion) {}
    public record Accepted(String conversationId, String turnId, String attemptId, String state, long version) {}
    public record Admission(Accepted result, boolean dispatch) {}
    record Receipt(String digest, Accepted result) {}

    // Keep field paths such as items[] usable while refusing pasted sample arrays in prose.
    private static final java.util.regex.Pattern EMBEDDED_ARRAY = java.util.regex.Pattern.compile(
            "\\[\\s*(?:[\"\\[\\d-]|true\\b|false\\b|null\\b)");

    private static String text(Submit input) {
        var value = input.text();
        if (input.decision() != null && value == null) {
            if (input.replyToTurnId() != null || input.editedTurnId() != null) throw invalid();
            return "";
        }
        if (value == null || value.isBlank() || value.length() > 24_000) throw invalid();
        if (input.inputFormat() != null && !Set.of("text", "json").contains(input.inputFormat())) throw invalid();
        if ("json".equals(input.inputFormat()) || value.indexOf('{') >= 0 || value.stripLeading().startsWith("[")
                || EMBEDDED_ARRAY.matcher(value).find())
            return AssistantStructureInput.normalize(value);
        if (sensitive(value)) throw invalid();
        return value;
    }

    private record ReferenceCheck(Admission replay, Map<String, SourceSchemaQueryService.DiscoveryBinding> discovery) {}

    private ReferenceCheck referenceCheck(Read db, String id, Submit input, String digest,
                                          Predicate<Set<String>> visible) {
        Header h = access.header(db, id);
        var replay = replay(db, id, input.clientTurnId(), digest, false);
        if (replay != null) return new ReferenceCheck(replay, Map.of());
        Head head = access.head(h);
        Proposal proposal = head.path().proposal();
        // Only a continuation of this pending design can reuse its witnessed discovery.
        boolean continuing = proposal != null && input.editedTurnId() == null && h.version() == input.expectedVersion()
                && head.path().branch().equals(input.branchId()) && proposal.basis().tag().equals(input.draftETag())
                && visible.test(head.dependencies()) && visible.test(proposal.dependencies())
                && "pending".equals(access.status(db, id, head));
        return new ReferenceCheck(null, continuing ? proposal.discovery() : Map.of());
    }

    public Admission accept(String id, Submit input) {
        key(input.clientTurnId());
        String message = text(input);
        String digest = access.digest(input);
        if (!"pipeline-assist".equals(input.capability())) throw invalid();
        var tables = new java.util.HashMap<String, Set<String>>();
        input.references().forEach(ref -> tables.computeIfAbsent(ref.sourceId(), ignored -> new java.util.HashSet<>()).add(ref.table()));
        var referenced = ConversationDependencies.capture(Set.of(), tables);
        if (!referenced.isEmpty()) {
            var visible = access.visibility();
            if (!visible.test(referenced)) throw missing();
            // A lost acceptance still identifies the same turn when discovery is offline.
            var check = access.read(db -> referenceCheck(db, id, input, digest, visible));
            if (check.replay() != null) {
                access.requireVisibleScopes(Set.of(referenced));
                return check.replay();
            }
            access.assistant().checkReferences(access.current(input.draftETag()), input.references(), check.discovery());
        }
        return access.writeVisible((db, visible) -> admit(db, visible, id, input, message, digest, referenced));
    }

    private Admission admit(Write db, Predicate<Set<String>> visible, String id, Submit input,
                            String message, String digest, Set<String> referenced) {
        Header h = access.header(db, id);
        if (!visible.test(referenced)) throw missing();
        // Another request may have committed while the schema was being checked.
        var replay = replay(db, id, input.clientTurnId(), digest, message.isEmpty());
        if (replay != null) return replay;
        version(h, input.expectedVersion());
        Head head = access.head(h);
        if (!visible.test(head.dependencies())) throw missing();
        idle(head);
        if (!head.path().branch().equals(input.branchId()) || db.draft().revision() != input.revision()
                || !DraftVersionTag.format(db.draft()).equals(input.draftETag())) throw changed();
        String turn = uuid();
        var parent = parent(db, id, input, head);
        var path = parent.advance(turn, input.editedTurnId() == null ? parent.branch() : uuid(), input.replyToTurnId());
        String replyTo = checkReply(db, id, input, parent, message, visible);
        long seq = head.lastSeq() + 1;
        var decision = input.decision();
        if (decision != null) path = apply(db, id, path, parent, decision, seq, visible);
        var q = new Question(message, digest, parent.tip(), "1", path, h.version() + 1,
                decision == null ? null : decision.type(), input.references(),
                input.editedTurnId() == null ? null : "previous." + head.path().tip(), replyTo);
        return storeQuestion(db, h, head, turn, input, q, referenced);
    }

    private String checkReply(Read db, String id, Submit input, Path parent, String message,
                              Predicate<Set<String>> visible) {
        // The same submission may change a requirement and ask a fresh question.
        // Its text cannot answer a prompt based on the superseded requirement.
        if (input.decision() != null && !"confirm".equals(input.decision().type())) return null;
        String replyTo = input.replyToTurnId() == null && !message.isEmpty()
                ? parent.pendingClarification() : input.replyToTurnId();
        if (replyTo == null) return null;
        var prior = ConversationClarification.read(access, db, id, replyTo, visible, new java.util.HashSet<>());
        if (!prior.choices().isEmpty()) {
            prior.scope(input.references());
            if (input.decision() != null) throw invalid();
        }
        return replyTo;
    }

    private Admission storeQuestion(Write db, Header h, Head head, String turn, Submit input,
                                    Question q, Set<String> referenced) {
        String id = h.id();
        long seq = head.lastSeq() + 1;
        var path = q.path();
        boolean local = q.text().isEmpty();
        String state = local ? "completed" : "accepted";
        String question = access.encode(q);
        long size = bytes(question);
        var combined = new java.util.LinkedHashSet<>(head.dependencies());
        combined.addAll(referenced);
        Set<String> dependencies = Set.copyOf(combined);
        var run = new Run(access.basis(db, path), state, local ? 2 : 0, dependencies,
                local ? "answer" : null, null, 0);
        String attempt = access.encode(run);
        List<String> parts = local ? List.of(
                access.encode(Map.of("type", "data-decision", "data",
                        Map.of("action", q.decision(), "sourceTurnId", input.decision().sourceTurnId()))),
                access.encode(Map.of("type", "finish", "state", state))) : List.of();
        if (local) size += bytes(attempt) + parts.stream().mapToLong(ConversationTurns::bytes).sum();
        else checkBudget(access, id, turn, "1", run);
        db.reserve(id, local ? 0 : 1, size + (local ? 0 : ALLOWANCE));
        db.append(id, new Turn(turn, seq, input.clientTurnId(), question));
        db.save(id, new Attempt(turn, "1", local ? 0 : deadline(), attempt));
        for (int i = 0; i < parts.size(); i++) db.append(id, new Part(turn, "1", i + 1L, parts.get(i)));
        Head updated = head.progress(seq, path, new Generation(turn, "1", state), dependencies, head.bytes() + size);
        Header next = access.update(db, h, updated, true);
        return new Admission(new Accepted(id, turn, "1", state, next.version()), !local);
    }

    private Admission replay(Read db, String id, String clientKey, String digest, boolean local) {
        var previous = db.submitted(id, clientKey).orElse(null);
        if (previous == null) return null;
        Question q = access.question(previous);
        if (!q.digest().equals(digest)) throw conflict();
        return new Admission(new Accepted(id, previous.id(), "1",
                local ? "completed" : "accepted", q.acceptedVersion()), false);
    }

    private Path parent(Read db, String id, Submit input, Head head) {
        if (input.editedTurnId() == null) {
            if (input.parentTurnId() != null && !input.parentTurnId().equals(head.path().tip())) throw changed();
            return head.path();
        }
        var original = ancestor(db, id, head.path(), key(input.editedTurnId()));
        if (!java.util.Objects.equals(original.parent(), input.parentTurnId())) throw changed();
        if (original.parent() == null) return Path.empty();
        return access.question(db.turn(id, original.parent()).orElseThrow(ConversationState::missing)).path();
    }

    private Question ancestor(Read db, String id, Path path, String target) {
        var targetRow = db.turn(id, target).orElseThrow(ConversationState::missing);
        var question = access.question(targetRow);
        if (path.branch().equals(question.path().branch()) && question.path().depth() <= path.depth()) return question;
        String tip = path.tip();
        long before = Long.MAX_VALUE;
        while (tip != null && before > targetRow.seq()) {
            var batch = ConversationHistory.branch(access, db, id, tip, before, 32);
            if (batch.isEmpty()) break;
            for (var row : batch) {
                if (target.equals(row.turn().id())) return row.question();
                if (row.turn().seq() < targetRow.seq()) throw changed();
            }
            tip = batch.getLast().question().parent();
            before = batch.getLast().turn().seq();
        }
        throw changed();
    }

    private Path apply(Read db, String id, Path path, Path parent, Decision decision, long seq, java.util.function.Predicate<Set<String>> visible) {
        String source = key(decision.sourceTurnId());
        Question original = ancestor(db, id, parent, source);
        if (original.text().isBlank() || !original.selected().equals(decision.attemptId())
                || !visible.test(access.run(db, id, source, original.selected()).dependencies())) throw changed();
        String ref = "confirm".equals(decision.type()) ? source : key(decision.requirementId());
        if ("withdraw".equals(decision.type()) && parent.requirements().stream().noneMatch(r ->
                r.id().equals(ref) && r.sourceTurnId().equals(source) && r.attemptId().equals(decision.attemptId()))) throw changed();
        return path.decide(key(decision.type()), new Requirement(ref, source, original.selected()), seq);
    }

    static long deadline() { return System.currentTimeMillis() + LEASE_MS; }

    public Admission action(String id, String turn, Action input, boolean retry) {
        String key = key(input.actionKey());
        String digest = access.digest(List.of(turn, retry, input));
        return access.writeVisible((db, visible) -> {
            Header h = access.header(db, id);
            var replay = replayAction(db, id, key, digest);
            if (replay != null) return replay;
            Head head = access.head(h);
            var gen = head.generation();
            if (!turn.equals(gen.turnId()) || !key(input.expectedAttempt()).equals(gen.attemptId())) throw changed();
            var old = access.run(db, id, turn, gen.attemptId());
            if (!visible.test(old.dependencies())) throw missing();
            String attempt = gen.attemptId();
            String state = old.state();
            if (retry) {
                version(h, input.expectedVersion());
                if (!gen.retryable() || !old.basis().equals(access.basis(db, head.path()))) throw changed();
                Turn row = db.turn(id, turn).orElseThrow(ConversationState::missing);
                Question q = access.question(row);
                attempt = Long.toString(Long.parseLong(attempt) + 1);
                state = "accepted";
                var admitted = new Run(old.basis(), state, 0, old.dependencies(), null, null, 0);
                checkBudget(access, id, turn, attempt, admitted);
                String selected = access.encode(new Question(q.text(), q.digest(), q.parent(), attempt, q.path(),
                        q.acceptedVersion(), q.decision(), q.references(), q.previousBranchId(), q.replyToTurnId()));
                long turnDelta = bytes(selected) - bytes(row.data());
                db.reserve(id, 1, ALLOWANCE + turnDelta);
                db.save(id, new Attempt(turn, attempt, deadline(), access.encode(admitted)));
                db.select(id, new Turn(turn, row.seq(), row.clientKey(), selected));
                h = access.update(db, h, head.progress(head.lastSeq(), q.path(), new Generation(turn, attempt, state),
                        old.dependencies(), head.bytes() + turnDelta), true);
            } else if (gen.active()) {
                version(h, input.expectedVersion());
                state = "cancelled";
                h = terminate(access, db, h, head, state, null);
            }
            var result = new Accepted(id, turn, attempt, state, h.version());
            // An already terminal attempt is its own stable observation. Fresh stop keys must not
            // manufacture unbounded action records for a transition that never happened.
            recordAction(db, h, key, digest, result, retry || gen.active());
            return new Admission(result, retry);
        });
    }

    private Admission replayAction(Read db, String id, String key, String digest) {
        var previous = db.receipt(id, key);
        if (previous.isEmpty()) return null;
        var receipt = access.json().readReceipt(id, key, previous.get());
        if (!digest.equals(receipt.get("digest"))) throw conflict();
        if (!(receipt.get("result") instanceof Map<?, ?> result)) throw ConversationCodec.unreadable(id + "/" + key, null);
        return new Admission(new Accepted((String) result.get("conversationId"), (String) result.get("turnId"),
                (String) result.get("attemptId"), (String) result.get("state"), ((Number) result.get("version")).longValue()), false);
    }

    private void recordAction(Write db, Header h, String key, String digest, Accepted result, boolean transitioned) {
        if (!transitioned) return;
        String receipt = access.encode(new Receipt(digest, result));
        db.recordReceipt(h.id(), key, receipt);
        var recorded = access.head(h);
        db.update(new Header(h.id(), h.createKey(), h.version(), h.activity(), access.encode(
                recorded.progress(recorded.lastSeq(), recorded.path(), recorded.generation(),
                        recorded.dependencies(), recorded.bytes() + bytes(receipt)))), h.version());
    }

    static long bytes(String encoded) { return encoded.getBytes(StandardCharsets.UTF_8).length; }

    // The reservation covers all retained attempt material, including the possible stop receipt.
    static void checkBudget(ConversationAccess a, String id, String turn, String attempt, Run run) {
        checkBudget(a, id, turn, attempt, run, 0);
    }

    private static void checkBudget(ConversationAccess a, String id, String turn, String attempt, Run run, long turnDelta) {
        // Bound every terminal state in one pass over the (potentially large) basis.
        // Reserve the longest state and the largest permitted failure parameters plus a stop receipt.
        var upperRun = new Run(run.basis(), "interrupted", run.through() + 1, run.dependencies(),
                run.outcome(), null, run.bytes());
        var terminal = Map.of("type", "finish", "state", "interrupted",
                "code", ControlError.MALFORMED_REQUEST.code(), "params", INVALID_INPUT);
        var receipt = new Receipt("0".repeat(64), new Accepted(id, turn, attempt, "cancelled", Long.MAX_VALUE));
        long upper = run.bytes() + bytes(a.encode(upperRun)) + bytes(a.encode(terminal))
                + receiptBytes("x".repeat(128), a.encode(receipt)) + Math.max(0, turnDelta);
        if (upper > ALLOWANCE) throw AiProviderService.error(ControlError.AI_ATTEMPT_STORAGE_LIMIT);
    }

    static Header terminate(ConversationAccess a, Write db, Header h, Head head, String state, TapstateException failure) {
        var gen = head.generation();
        if (!gen.active()) throw conflict();
        var run = a.run(db, h.id(), gen.turnId(), gen.attemptId());
        var path = head.path();
        Turn replacement = null;
        long turnDelta = 0;
        if ("completed".equals(state)) {
            var turn = db.turn(h.id(), gen.turnId()).orElseThrow(ConversationState::missing);
            var q = a.question(turn);
            path = path.result(path.proposal(), "input_required".equals(run.outcome()));
            String selected = a.encode(new Question(q.text(), q.digest(), q.parent(), q.selected(), path,
                    q.acceptedVersion(), q.decision(), q.references(), q.previousBranchId(), q.replyToTurnId()));
            replacement = new Turn(turn.id(), turn.seq(), turn.clientKey(), selected);
            turnDelta = bytes(selected) - bytes(turn.data());
            // A rejected completion leaves the previously committed attempt small enough to fail safely.
            checkBudget(a, h.id(), gen.turnId(), gen.attemptId(), run, turnDelta);
        }
        long end = run.through() + 1;
        var event = new java.util.LinkedHashMap<String,Object>();
        event.put("type", "finish");
        event.put("state", state);
        if (failure != null) {
            event.put("code", failure.code().code());
            if (failure.code() == ControlError.MALFORMED_REQUEST && INVALID_INPUT.equals(failure.args()))
                event.put("params", INVALID_INPUT);
        }
        String terminal = a.encode(event);
        db.append(h.id(), new Part(gen.turnId(), gen.attemptId(), end, terminal));
        var result = new Run(run.basis(), state, end, run.dependencies(),
                "completed".equals(state) ? run.outcome() : null, null, run.bytes());
        String encoded = a.encode(result);
        db.save(h.id(), new Attempt(gen.turnId(), gen.attemptId(), 0, encoded));
        long retained = run.bytes() + bytes(terminal) + bytes(encoded) + turnDelta;
        db.reserve(h.id(), -1, retained - ALLOWANCE);
        if (replacement != null) db.select(h.id(), replacement);
        var next = head.progress(head.lastSeq(), path, new Generation(gen.turnId(), gen.attemptId(), state),
                run.dependencies(), head.bytes() + retained);
        return a.update(db, h, next, true);
    }
}
