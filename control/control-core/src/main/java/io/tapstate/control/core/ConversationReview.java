package io.tapstate.control.core;

import io.tapstate.spi.store.PipelineDraft;
import java.util.List;
import java.util.Map;

import static io.tapstate.control.core.ConversationState.*;
import static io.tapstate.control.core.ConversationAccess.*;
import static io.tapstate.spi.store.AiConversationStore.*;

/** A proof covers both the proposal's immutable basis and the precise draft mutation reviewed. */
public final class ConversationReview {
    public record Review(long expectedVersion, String draftETag, Map<String,Object> draft) {}
    private record Reviewed(Map<String,Object> wizard, Proposal proposal, String binding) {}
    private record Validation(ConversationDependencies.Snapshot connections, String binding, String evidenceDigest,
                              Runnable verifyEvidence) {
        void recheck(ConversationAccess access, Read db, Proposal proposal) {
            if (!binding.equals(connections.connectionDigest(proposal.dependencies(), access, db))) throw changed();
        }
    }
    public record Reject(long expectedVersion, String actionKey) {}
    record Proof(String conversation, String proposal, String branch, long version, Basis basis,
                 String bodyDigest, String evidenceDigest, long expires) {}
    record Receipt(String digest, String status, long revision, String draftETag) {}
    /** Keeps semantic projection order in review proofs without ordering ordinary JSON objects. */
    private static Object reviewedDraft(Map<String,Object> body) {
        var orders = projectionOrders(body);
        return orders.isEmpty() ? body : List.of(body, orders);
    }

    public static List<List<String>> projectionOrders(Map<String,Object> body) {
        var orders = new java.util.ArrayList<List<String>>();
        if (body.get("wizard") instanceof Map<?,?> wizard) {
            if (wizard.get("root") instanceof Map<?,?> root) projectionOrders(root.get("preTransforms"), orders);
            if (wizard.get("related") instanceof List<?> related) {
                for (Object value : related) {
                    if (value instanceof Map<?,?> node) projectionOrders(node.get("preTransforms"), orders);
                }
            }
            projectionOrders(wizard.get("transforms"), orders);
        }
        return orders;
    }

    private static void projectionOrders(Object raw, List<List<String>> orders) {
        if (!(raw instanceof List<?> transforms)) return;
        for (Object value : transforms) {
            if (value instanceof Map<?,?> transform && "map".equals(transform.get("type"))
                    && transform.get("fields") instanceof Map<?,?> fields) {
                orders.add(fields.keySet().stream().map(String::valueOf).toList());
            }
        }
    }

    private final ConversationAccess a;

    public ConversationReview(ConversationAccess access) { this.a = access; }

    static Map<String,Object> candidate(ConversationAccess a, Read db, String id, Proposal p) {
        var parts = db.parts(id, p.turn(), p.attempt(), p.part() - 1, p.part(), 1);
        if (parts.size() != 1) throw changed();
        var event = a.json().readPart(parts.getFirst());
        if (!p.id().equals(event.get("proposalId")) || !"data-proposal".equals(event.get("type"))) throw changed();
        return ConversationCodec.object(ConversationCodec.object(event.get("data")).get("candidateWizard"));
    }

    private Head pending(Read db, Header header, long expected, String proposal, boolean forSave, java.util.function.Predicate<java.util.Set<String>> visible) {
        version(header, expected);
        Head head = a.head(header);
        idle(head);
        Proposal p = head.path().proposal();
        if (p == null || !p.id().equals(proposal) || !visible.test(p.dependencies())) throw missing();
        String status = a.status(db, header.id(), head);
        if (forSave ? !"review".equals(nextAction(head, status))
                : !"pending".equals(status) && !"stale".equals(status)) throw changed();
        return head;
    }

    public Map<String,String> review(String id, String proposal, Review input) {
        if (input.draft() == null) throw invalid();
        PipelineDraft base = a.current(input.draftETag());
        var validated = validate(id, proposal, input, base);
        validated.verifyEvidence().run();
        var visible = a.visibility().checkedAgainst(validated.connections());
        return a.read(db -> {
            var head = pending(db, a.header(db, id), input.expectedVersion(), proposal, true, visible);
            if (!DraftVersionTag.format(db.draft()).equals(input.draftETag())) throw changed();
            validated.recheck(a, db, head.path().proposal());
            var proof = new Proof(id, proposal, head.path().branch(), input.expectedVersion(),
                    a.basis(db, head.path()), a.digest(reviewedDraft(input.draft())),
                    validated.evidenceDigest(), System.currentTimeMillis() + 300_000);
            return Map.of("reviewToken", db.seal("apply", a.encode(proof)), "draftETag", input.draftETag());
        });
    }

    private Validation validate(String id, String proposal, Review input, PipelineDraft base) {
        var visible = a.visibility();
        var view = a.read(db -> {
            var head = pending(db, a.header(db, id), input.expectedVersion(), proposal, true, visible);
            var p = head.path().proposal();
            return new Reviewed(candidate(a, db, id, p), p, visible.connectionDigest(p.dependencies(), a, db));
        });
        var original = view.proposal();
        java.util.function.Supplier<Map<String,Object>> discovery = () ->
                a.assistant().reviewContext(base, view.wizard(), original);
        var context = discovery.get();
        String connections = view.binding();
        var result = a.assistant().validateAuthorized(base, view.wizard(), context, a.locale());
        if (!Boolean.TRUE.equals(result.get("valid"))) throw changed();
        checkEvidence(a, original, result, context, connections);
        a.json().checkMutation(base, ConversationCodec.object(result.get("candidateWizard")), input.draft(), a.actor());
        // Discovery can change independently of the Source configuration. Recheck the
        // selected tables, keys and columns at the write boundary without a model call.
        var evidence = context.getOrDefault("sources", List.of());
        return new Validation(visible, connections, a.digest(List.of(connections, evidence)), () -> {
            if (!java.util.Objects.equals(evidence, discovery.get().getOrDefault("sources", List.of()))) throw changed();
        });
    }

    static void checkEvidence(ConversationAccess a, Proposal original, Map<String,Object> result,
            Map<String,Object> context, String connections) {
        var evidence = a.assistant().inputEvidence(result, context);
        if (!ConversationDependencies.proposalDigest(connections, result, evidence, a).equals(original.bindingDigest())) {
            throw changed();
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

    public void reject(String id, String proposal, Reject input) {
        String action = key(input.actionKey());
        String digest = a.digest(List.of("reject", proposal, input));
        a.writeVisible((db, visible) -> {
            Header h = a.header(db, id);
            var prior = db.receipt(id, action);
            if (prior.isPresent()) {
                checkReceipt(id, action, prior.get(), digest, "rejected");
                return null;
            }
            Head head = pending(db, h, input.expectedVersion(), proposal, false, visible);
            dispose(db, h, head, "rejected");
            db.recordReceipt(id, action, a.encode(new Receipt(digest, "rejected", db.draft().revision(),
                    DraftVersionTag.format(db.draft()))));
            return null;
        });
    }

    public Object receipt(String id, String action) {
        return a.read(db -> {
            a.header(db, id);
            var receipt = a.json().readReceipt(id, key(action), db.receipt(id, action).orElseThrow(ConversationState::missing));
            receipt.remove("digest");
            return receipt;
        });
    }

    public ApplyResult apply(String tag, String token, String action, Map<String,Object> body, PipelineDraft replacement) {
        key(action);
        String digest = a.digest(List.of("apply", tag, token, reviewedDraft(body)));
        // Only a new mutation consumes a time-limited review. An exact retry can still read
        // its scoped receipt after the review expires or a sibling updates the draft.
        if (token.length() > 4096) throw invalid();
        var proof = a.read(db -> {
            try { return a.json().readValue(db.unseal("apply", token), Proof.class); }
            catch (io.tapstate.core.common.TapstateException | IllegalArgumentException ex) {
                throw new io.tapstate.core.common.TapstateException(io.tapstate.control.core.ControlError.MALFORMED_REQUEST,
                        Map.of("reason", "invalid review token"), ex);
            }
        });
        String id = proof.conversation();
        var prior = a.read(db -> {
            a.header(db, id);
            return db.receipt(id, action);
        });
        if (prior.isPresent()) return replay(id, action, prior.get(), digest);
        try {
            return commit(proof, tag, action, digest, body, replacement);
        } catch (io.tapstate.core.common.TapstateException failure) {
            if (failure.code() != io.tapstate.control.core.ControlError.AI_CONVERSATION_CHANGED
                    && failure.code() != io.tapstate.control.core.PipelineDraftError.REVISION_CONFLICT) throw failure;
            // Another copy of this exact action may have committed while we revalidated the schema.
            return a.read(db -> {
                a.header(db, id);
                return replay(id, action, db.receipt(id, action).orElseThrow(() -> failure), digest);
            });
        }
    }

    private ApplyResult commit(Proof proof, String tag, String action, String digest, Map<String,Object> body,
                               PipelineDraft replacement) {
        String id = proof.conversation();
        if (proof.expires() <= System.currentTimeMillis()) throw changed();
        PipelineDraft current = a.current(tag);
        if (!tag.equals(proof.basis().tag()) || !proof.bodyDigest().equals(a.digest(reviewedDraft(body)))) throw changed();
        var validated = validate(id, proof.proposal(), new Review(proof.version(), tag, body), current);
        return a.writeVisible(validated.connections(), validated.verifyEvidence(), (db, visible) -> {
            Header h = a.header(db, id);
            var previous = db.receipt(id, action);
            if (previous.isPresent()) {
                return replay(id, action, previous.get(), digest);
            }
            Head head = pending(db, h, proof.version(), proof.proposal(), true, visible);
            if (proof.expires() <= System.currentTimeMillis() || !proof.branch().equals(head.path().branch())
                    || !proof.basis().equals(a.basis(db, head.path()))
                    || !validated.evidenceDigest().equals(proof.evidenceDigest()))
                throw changed();
            validated.recheck(a, db, head.path().proposal());
            var saved = a.drafts().saveReviewed(db, current, replacement, a.actor(), body.get("settings") != null);
            dispose(db, h, head, "applied");
            db.recordReceipt(id, action, a.encode(new Receipt(digest, "applied", saved.revision(), DraftVersionTag.format(saved))));
            return new ApplyResult(saved, null);
        });
    }

    public record ApplyResult(PipelineDraft saved, Map<String,Object> receipt) {}

    private Map<String,Object> checkReceipt(String id, String action, String receipt, String digest, String status) {
        var fields = a.json().readReceipt(id, action, receipt);
        if (!digest.equals(fields.get("digest"))) throw conflict();
        if (!status.equals(fields.get("status"))) throw ConversationCodec.unreadable(id + "/" + action, null);
        return fields;
    }

    private ApplyResult replay(String id, String action, String receipt, String digest) {
        var fields = checkReceipt(id, action, receipt, digest, "applied");
        fields.remove("digest");
        return new ApplyResult(null, fields);
    }
}
