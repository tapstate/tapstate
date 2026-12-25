package io.tapstate.control.restapi;

import io.tapstate.control.core.AiProviderService;
import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.CredentialType;
import io.tapstate.control.core.Operation;
import io.tapstate.control.core.PipelineDraftService;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.AiConversationStore;
import io.tapstate.spi.store.PipelineDraft;
import jakarta.servlet.http.HttpServletRequest;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.SerializationFeature;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.Supplier;

import static io.tapstate.control.core.ConversationState.*;
import static io.tapstate.spi.store.AiConversationStore.*;

/** Authorization, canonicalization and codec shared by one request and its explicitly captured worker. */
record ConversationAccess(AiConversationStore store, Scope scope, String actor, PipelineDraftService drafts,
                          PipelineAssistantController assistant, ObjectMapper json, Locale locale, Runnable guard) {
    static Optional<ConversationAccess> resolve(String id, HttpServletRequest request, PipelineDraftService drafts,
            AiProviderController providers, PipelineAssistantController assistant, ObjectMapper json) {
        var principal = AuthenticatedCaller.principal();
        if (principal.credentialType() == CredentialType.MACHINE_TOKEN || drafts == null) return Optional.empty();
        var store = drafts.conversations().orElse(null);
        if (store == null) return Optional.empty();
        var workspace = providers.workspace(request);
        var original = AuthenticatedCaller.requestGuard();
        Runnable active = principal.credentialType() == CredentialType.CLOUD_SESSION
                ? () -> { original.run(); workspace.requireActive().run(); } : original;
        active.run();
        String account = principal.credentialType() == CredentialType.CLOUD_SESSION
                ? principal.subject() : store.localAccount(principal.subject()).orElse(null);
        if (account == null) return Optional.empty();
        var context = new Scope(workspace.owner(), principal.credentialType().name() + "/" + account, id);
        return Optional.of(new ConversationAccess(store, context, principal.subject(), drafts,
                assistant, json, ApiExceptionHandler.localeFor(request), active));
    }

    <T> T audit(Operation operation, Supplier<T> action) {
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
    static void requireWizard(Read db) {
        if (db.draft() == null || db.draft().mode() != PipelineDraft.Mode.WIZARD) throw missing();
    }
    PipelineDraft current(String tag) {
        var draft = drafts.find(scope.pipelineId()).orElseThrow(ConversationAccess::absent);
        if (!DraftEntityTag.format(draft).equals(tag)) throw changed();
        return draft;
    }
    static TapstateException absent() { return missing(); }
    static String uuid() { return UUID.randomUUID().toString(); }
    String encode(Object data) { return json.writeValueAsString(data); }
    String digest(Object data) {
        return CanonicalHash.ofText(json.writer().with(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
                .writeValueAsString(data));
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
        catch (TapstateException | IllegalArgumentException | tools.jackson.core.JacksonException ex) {
            throw new TapstateException(ControlError.MALFORMED_REQUEST, Map.of("reason", "invalid conversation cursor"), ex);
        }
    }
    Header header(Read db, String id) { return db.header(id).orElseThrow(ConversationAccess::absent); }
    Head head(Header h) { return json.readValue(h.data(), Head.class); }
    Question question(Turn turn) { return json.readValue(turn.data(), Question.class); }
    Run run(Attempt attempt) { return json.readValue(attempt.data(), Run.class); }
    Run run(Read db, String id, String turn, String attempt) {
        return run(db.attempt(id, turn, attempt).orElseThrow(ConversationAccess::absent));
    }
    Basis basis(Read db, Path path) {
        return new Basis(DraftEntityTag.format(db.draft()), digest(java.util.List.of(path.historyFloor(), path.requirements())));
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
    boolean visible(Set<String> ids) { return ids.isEmpty() || assistant.dependenciesVisible(ids); }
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
