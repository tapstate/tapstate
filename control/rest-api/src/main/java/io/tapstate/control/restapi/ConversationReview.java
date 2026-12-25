package io.tapstate.control.restapi;

import io.tapstate.control.core.ConversationState;
import io.tapstate.spi.store.PipelineDraft;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static io.tapstate.control.core.ConversationState.*;
import static io.tapstate.control.restapi.ConversationAccess.*;
import static io.tapstate.spi.store.AiConversationStore.*;

/** A proof covers both the proposal's immutable basis and the precise draft mutation reviewed. */
final class ConversationReview {
    record Review(long expectedVersion, String draftETag, Map<String,Object> draft) {}
    private record Reviewed(Map<String,Object> wizard, List<Reference> references) {}
    record Reject(long expectedVersion, String actionKey) {}
    record Proof(String conversation, String proposal, String branch, long version, Basis basis,
                 String bodyDigest, long expires) {}
    record Receipt(String digest, String status, long revision, String draftETag) {}
    private final ConversationAccess a;

    ConversationReview(ConversationAccess access) { this.a = access; }

    static Map<String,Object> candidate(ConversationAccess a, Read db, String id, Proposal p) {
        var parts = db.parts(id, p.turn(), p.attempt(), p.part() - 1, p.part(), 1);
        if (parts.size() != 1) throw changed();
        var event = a.fields(parts.getFirst().data());
        if (!p.id().equals(event.get("proposalId")) || !"data-proposal".equals(event.get("type"))) throw changed();
        return AssistantWizardJson.object(AssistantWizardJson.object(event.get("data")).get("candidateWizard"));
    }

    private Head pending(Read db, Header header, long expected, String proposal, boolean forSave, java.util.Set<String> visible) {
        version(header, expected);
        Head head = a.head(header);
        idle(head);
        Proposal p = head.path().proposal();
        if (p == null || !p.id().equals(proposal) || !visible.containsAll(p.dependencies())) throw missing();
        String status = a.status(db, header.id(), head);
        if (forSave ? !"pending".equals(status) || head.path().clarification() != null
                : !"pending".equals(status) && !"stale".equals(status)) throw changed();
        return head;
    }

    Map<String,String> review(String id, String proposal, Review input) {
        if (input.draft() == null) throw invalid();
        PipelineDraft base = a.current(input.draftETag());
        validate(id, proposal, input, base);
        var visible = a.assistant().visibleSources();
        return a.read(db -> {
            var head = pending(db, a.header(db, id), input.expectedVersion(), proposal, true, visible);
            if (!DraftEntityTag.format(db.draft()).equals(input.draftETag())) throw changed();
            var proof = new Proof(id, proposal, head.path().branch(), input.expectedVersion(),
                    a.basis(db, head.path()), a.digest(input.draft()), System.currentTimeMillis() + 300_000);
            return Map.of("reviewToken", db.seal("apply", a.encode(proof)), "draftETag", input.draftETag());
        });
    }

    private void validate(String id, String proposal, Review input, PipelineDraft base) {
        var visible = a.assistant().visibleSources();
        var view = a.read(db -> {
            var head = pending(db, a.header(db, id), input.expectedVersion(), proposal, true, visible);
            var p = head.path().proposal();
            var q = a.question(db.turn(id, p.turn()).orElseThrow(ConversationState::missing));
            var refs = q.references();
            if (q.replyToTurnId() != null) {
                refs = ConversationClarification.read(a, db, id, q.replyToTurnId(), visible,
                        new java.util.HashSet<>()).scope(refs);
            }
            return new Reviewed(candidate(a, db, id, p), refs);
        });
        var context = a.assistant().authorizedContext(base, List.of(), Map.of(), view.wizard(), view.references());
        var result = a.assistant().validateAuthorized(base, view.wizard(), context, a.locale());
        if (!Boolean.TRUE.equals(result.get("valid"))) throw changed();
        checkMutation(base, AssistantWizardJson.object(result.get("candidateWizard")), input.draft());
    }

    void checkMutation(PipelineDraft base, Map<String,Object> view, Map<String,Object> body) {
        var expected = new LinkedHashMap<>(PipelineDraftJson.write(a.json(), base));
        expected.put("wizard", AssistantWizardJson.wire(view, AssistantWizardJson.object(expected.get("wizard"))));
        try {
            var target = PipelineDraftJson.read(a.json(), expected, base.pipelineId(), base.revision() + 1, a.actor());
            var actual = PipelineDraftJson.read(a.json(), body, base.pipelineId(), base.revision() + 1, a.actor());
            if (!actual.equals(target)) throw changed();
        } catch (IllegalArgumentException | tools.jackson.core.JacksonException ex) {
            throw invalid();
        }
    }

    private void dispose(Write db, Header h, Head head, String disposition) {
        var p = head.path().proposal();
        Run run = a.run(db, h.id(), p.turn(), p.attempt());
        if (!"completed".equals(run.state()) || run.disposition() != null) throw changed();
        var disposed = new Run(run.basis(), run.state(), run.through(), run.dependencies(),
                run.outcome(), disposition, run.bytes());
        db.save(h.id(), new Attempt(p.turn(), p.attempt(), 0, a.encode(disposed)));
        a.update(db, h, head, true);
    }

    void reject(String id, String proposal, Reject input) {
        String action = key(input.actionKey());
        String digest = a.digest(List.of("reject", proposal, input));
        var visible = a.assistant().visibleSources();
        a.write(db -> {
            Header h = a.header(db, id);
            var prior = db.receipt(id, action);
            if (prior.isPresent()) {
                if (!digest.equals(a.fields(prior.get()).get("digest"))) throw conflict();
                return null;
            }
            Head head = pending(db, h, input.expectedVersion(), proposal, false, visible);
            dispose(db, h, head, "rejected");
            db.record(id, action, a.encode(new Receipt(digest, "rejected", db.draft().revision(),
                    DraftEntityTag.format(db.draft()))));
            return null;
        });
    }

    Object receipt(String id, String action) {
        return a.read(db -> {
            a.header(db, id);
            var receipt = a.fields(db.receipt(id, key(action)).orElseThrow(ConversationState::missing));
            receipt.remove("digest");
            return receipt;
        });
    }

    ApplyResult apply(String tag, String token, String action, Map<String,Object> body, PipelineDraft replacement) {
        key(action);
        String digest = a.digest(List.of("apply", tag, token, body));
        // Only a new mutation consumes a time-limited review. An exact retry can still read
        // its scoped receipt after the review expires or a sibling updates the draft.
        if (token.length() > 4096) throw invalid();
        var proof = a.read(db -> {
            try { return a.json().readValue(db.unseal("apply", token), Proof.class); }
            catch (io.tapstate.core.common.TapstateException | tools.jackson.core.JacksonException | IllegalArgumentException ex) {
                throw new io.tapstate.core.common.TapstateException(io.tapstate.control.core.ControlError.MALFORMED_REQUEST,
                        Map.of("reason", "invalid review token"), ex);
            }
        });
        String id = proof.conversation();
        var prior = a.read(db -> {
            a.header(db, id);
            return db.receipt(id, action);
        });
        if (prior.isPresent()) return replay(prior.get(), digest);
        try {
            return commit(proof, tag, action, digest, body, replacement);
        } catch (io.tapstate.core.common.TapstateException failure) {
            if (failure.code() != io.tapstate.control.core.ControlError.AI_CONVERSATION_CHANGED
                    && failure.code() != io.tapstate.control.core.PipelineDraftError.REVISION_CONFLICT) throw failure;
            // Another copy of this exact action may have committed while we revalidated the schema.
            return a.read(db -> {
                a.header(db, id);
                return replay(db.receipt(id, action).orElseThrow(() -> failure), digest);
            });
        }
    }

    private ApplyResult commit(Proof proof, String tag, String action, String digest, Map<String,Object> body,
                               PipelineDraft replacement) {
        String id = proof.conversation();
        if (proof.expires() <= System.currentTimeMillis()) throw changed();
        PipelineDraft current = a.current(tag);
        if (!tag.equals(proof.basis().tag()) || !proof.bodyDigest().equals(a.digest(body))) throw changed();
        validate(id, proof.proposal(), new Review(proof.version(), tag, body), current);
        var visible = a.assistant().visibleSources();
        return a.write(db -> {
            Header h = a.header(db, id);
            var previous = db.receipt(id, action);
            if (previous.isPresent()) {
                return replay(previous.get(), digest);
            }
            Head head = pending(db, h, proof.version(), proof.proposal(), true, visible);
            if (proof.expires() <= System.currentTimeMillis() || !proof.branch().equals(head.path().branch())
                    || !proof.basis().equals(a.basis(db, head.path()))) throw changed();
            var saved = a.drafts().saveReviewed(db, current, replacement, a.actor(), body.get("settings") != null);
            dispose(db, h, head, "applied");
            db.record(id, action, a.encode(new Receipt(digest, "applied", saved.revision(), DraftEntityTag.format(saved))));
            return new ApplyResult(saved, null);
        });
    }

    record ApplyResult(PipelineDraft saved, Map<String,Object> receipt) {}

    private void checkReceipt(String receipt, String digest) {
        if (!digest.equals(a.fields(receipt).get("digest"))) throw conflict();
    }

    private ApplyResult replay(String receipt, String digest) {
        checkReceipt(receipt, digest);
        var fields = a.fields(receipt);
        fields.remove("digest");
        return new ApplyResult(null, fields);
    }
}
