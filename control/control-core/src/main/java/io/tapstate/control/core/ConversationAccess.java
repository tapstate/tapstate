package io.tapstate.control.core;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.AiConversationStore;
import io.tapstate.spi.store.AiConversationStore.Scope;
import io.tapstate.spi.store.PipelineDraft;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

import static io.tapstate.control.core.ConversationState.*;
import static io.tapstate.spi.store.AiConversationStore.*;

/** Authorization, canonicalization and codec shared by one request and its explicitly captured worker. */
public final class ConversationAccess {
    private final AiConversationStore store;
    private final Scope scope;
    private final String actor;
    private final PipelineDraftService drafts;
    private final ConversationAssistant assistant;
    private final ConversationCodec json;
    private final Locale locale;
    private final Runnable guard;

    ConversationAccess(AiConversationStore store, Scope scope, String actor, PipelineDraftService drafts,
                       ConversationAssistant assistant, ConversationCodec json, Locale locale, Runnable guard) {
        this.store = store;
        this.scope = scope;
        this.actor = actor;
        this.drafts = drafts;
        this.assistant = assistant;
        this.json = json;
        this.locale = locale;
        this.guard = guard;
    }

    Scope scope() { return scope; }
    public String actor() { return actor; }
    PipelineDraftService drafts() { return drafts; }
    ConversationAssistant assistant() { return assistant; }
    ConversationCodec json() { return json; }
    Locale locale() { return locale; }
    public Runnable guard() { return guard; }

    <T> T create(Function<Write,T> action) { return store.create(scope, guard, action); }


    public static Optional<ConversationAccess> open(String pipeline, String workspace, String subject,
            CredentialType type, PipelineDraftService drafts, ConversationAssistant assistant,
            ConversationCodec codec, Locale locale, Runnable active) {
        var store = drafts.conversations().orElse(null);
        if (store == null || type == CredentialType.MACHINE_TOKEN) return Optional.empty();
        active.run();
        String account = type == CredentialType.CLOUD_SESSION ? subject : store.localAccount(subject).orElse(null);
        if (account == null) return Optional.empty();
        var scope = new Scope(workspace, type.name() + "/" + account, pipeline);
        return Optional.of(new ConversationAccess(store, scope, subject, drafts, assistant, codec, locale, active));
    }

    public boolean available() {
        return store.read(scope, db -> db.draft() != null && db.draft().mode() == PipelineDraft.Mode.WIZARD);
    }

    public <T> T audit(Operation operation, Supplier<T> action) {
        return drafts.auditedConversation(operation, actor, scope.pipelineId(), action);
    }
    <T> T read(Function<Read,T> action) {
        guard.run();
        T result = store.read(scope, db -> { requireWizard(db); return action.apply(db); });
        guard.run();
        return result;
    }
    <T> T write(Function<Write,T> action) {
        return write(guard, action);
    }
    <T> T write(Runnable requireActive, Function<Write,T> action) {
        return store.write(scope, requireActive, db -> {
            requireWizard(db);
            if (db.epoch() == null) throw missing();
            return action.apply(db);
        });
    }

    // Keep each dependency group independent. A table on one row cannot authorize a different row.
    void requireVisibleScopes(Set<Set<String>> scopes) {
        requireVisibleScopes(scopes, null);
    }

    private void requireVisibleScopes(Set<Set<String>> scopes, ConversationDependencies.Snapshot validated) {
        if (!scopes.isEmpty()) {
            var current = visibility(validated);
            if (scopes.stream().anyMatch(dependencies -> !current.test(dependencies))) throw missing();
        }
        guard.run();
    }

    <T> T writeVisible(BiFunction<Write, Predicate<Set<String>>, T> action) {
        return writeVisible(null, () -> {}, action);
    }

    <T> T writeVisible(ConversationDependencies.Snapshot validated, Runnable verifyEvidence,
                       BiFunction<Write, Predicate<Set<String>>, T> action) {
        var scopes = new java.util.LinkedHashSet<Set<String>>();
        // The store guards every transaction attempt and guards it again before commit.
        return write(() -> {
            requireVisibleScopes(scopes, validated);
            if (validated != null && !scopes.isEmpty()) {
                verifyEvidence.run();
                // Discovery may outlive the caller's session.
                guard.run();
            }
        }, db -> {
            scopes.clear();
            var current = visibility(validated);
            return action.apply(db, dependencies -> {
                if (dependencies.isEmpty()) return true;
                if (!current.test(dependencies)) return false;
                scopes.add(Set.copyOf(dependencies));
                return true;
            });
        });
    }


    static void requireWizard(Read db) {
        if (db.draft() == null || db.draft().mode() != PipelineDraft.Mode.WIZARD) throw missing();
    }
    PipelineDraft current(String tag) {
        var draft = drafts.find(scope.pipelineId()).orElseThrow(ConversationAccess::absent);
        if (!DraftVersionTag.format(draft).equals(tag)) throw changed();
        return draft;
    }
    static TapstateException absent() { return missing(); }
    static String uuid() { return UUID.randomUUID().toString(); }
    public String encode(Object data) { return json.writeValueAsString(data); }
    String digest(Object data) {
        return CanonicalHash.ofText(json.canonical(data));
    }
    String cursor(Read db, String purpose, Object value) {
        return db.seal("cursor/" + purpose, (System.currentTimeMillis() + 3_600_000) + "/" + encode(value));
    }
    <T> T cursor(Read db, String purpose, String raw, Class<T> type) {
        if (raw == null || raw.length() > 4096) throw invalid();
        try {
            String decoded = db.unseal("cursor/" + purpose, raw);
            int split = decoded.indexOf('/');
            if (split < 1 || Long.parseLong(decoded.substring(0, split)) < System.currentTimeMillis()) throw invalid();
            return json.readValue(decoded.substring(split + 1), type);
        }
        catch (TapstateException | IllegalArgumentException ex) {
            throw new TapstateException(ControlError.MALFORMED_REQUEST, Map.of("reason", "invalid conversation cursor"), ex);
        }
    }
    Header header(Read db, String id) { return db.header(id).orElseThrow(ConversationAccess::absent); }
    Head head(Header h) { return json.readHead(h); }
    Question question(Turn turn) { return json.readValue(turn.data(), Question.class); }
    Run run(Attempt attempt) { return json.readRun(attempt); }
    Run run(Read db, String id, String turn, String attempt) {
        return run(db.attempt(id, turn, attempt).orElseThrow(ConversationAccess::absent));
    }
    Basis basis(Read db, Path path) {
        return new Basis(DraftVersionTag.format(db.draft()), digest(java.util.List.of(path.historyFloor(), path.requirements())));
    }
    java.util.Map<Ref, Run> runs(Read db, java.util.List<Ref> refs) {
        var runs = new java.util.HashMap<Ref, Run>();
        db.attempts(refs).forEach((ref, attempt) -> runs.put(ref, run(attempt)));
        if (!runs.keySet().containsAll(refs)) throw missing();
        return runs;
    }
    String status(Read db, String id, Head head) {
        Proposal p = head.path().proposal();
        if (p == null) return null;
        return proposalStatus(p, basis(db, head.path()), run(db, id, p.turn(), p.attempt()).disposition());
    }
    Header update(Write db, Header old, Head head, boolean touch) {
        var next = new Header(old.id(), old.createKey(), old.version() + 1,
                touch ? System.currentTimeMillis() : old.activity(), encode(head));
        db.update(next, old.version());
        return next;
    }
    ConversationDependencies.Snapshot visibility() { return assistant.sourceSnapshot(); }
    private Predicate<Set<String>> visibility(ConversationDependencies.Snapshot validated) {
        var current = visibility();
        return validated == null ? current : current.checkedAgainst(validated);
    }
    boolean visible(Set<String> ids) { return ids.isEmpty() || visibility().test(ids); }
    static void version(Header h, long expected) { if (h.version() != expected) throw changed(); }
    static void idle(Head h) {
        if (h.generation().active()) throw AiProviderService.error(ControlError.AI_CONVERSATION_BUSY);
    }
    static String key(String value) {
        if (value == null || !value.matches("[A-Za-z0-9._:-]{1,128}")) throw invalid();
        return value;
    }
    @SuppressWarnings("unchecked")
    Map<String,Object> fields(String data) { return json.readValue(data, LinkedHashMap.class); }
    static Object page(Object rows, String cursor) {
        var result = new LinkedHashMap<String,Object>();
        result.put("items", rows);
        result.put("nextCursor", cursor);
        return result;
    }
}
