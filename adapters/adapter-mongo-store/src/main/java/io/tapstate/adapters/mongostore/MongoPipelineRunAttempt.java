package io.tapstate.adapters.mongostore;

import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.spi.store.ConnectorRunBindings;
import io.tapstate.spi.store.PipelineRunAttempt;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelineIntentSnapshot;
import io.tapstate.spi.store.WorkloadClaimFence;
import org.bson.Document;

import java.time.Instant;
import java.util.UUID;
import java.util.regex.Pattern;

final class MongoPipelineRunAttempt {
    private static final String ATTEMPT_ID = "attemptId";
    private static final String INTENT_REVISION = "intentRevision";
    static final String FIELD = "runAnalytics";
    static final String TERMINAL_FIELD = "terminalRunAnalytics";
    private static final Pattern CATEGORY = Pattern.compile("[a-z0-9_-]{1,32}");

    private MongoPipelineRunAttempt() {}

    /** Domain-local bridge from a synchronous engine signal to the original fenced checkpoint transaction. */
    static final class Observations {
        private record Fact(PipelineIntentScope scope, WorkloadClaimFence fence, UUID id, Evidence evidence) {
            boolean matches(PipelineIntentScope pipeline, WorkloadClaimFence claim, PipelineRunAttempt attempt) {
                if (!id.equals(attempt.attemptId()) || !scope.equals(pipeline)) return false;
                // Only a pending admission can span topology alignment and one submission. The
                // terminal transaction still proves the exact live claim before using this hint.
                if (evidence.at() != null) return fence.equals(claim);
                long advance = claim.executionGeneration() - fence.executionGeneration();
                return fence.key().equals(claim.key()) && fence.owner().equals(claim.owner())
                        && fence.claimGeneration() == claim.claimGeneration() && advance >= 0 && advance <= 1
                        && fence.topologyRevision() <= claim.topologyRevision();
            }
        }

        private final java.util.concurrent.ConcurrentMap<String, Fact> pending = new java.util.concurrent.ConcurrentHashMap<>();

        Instant observe(PipelineIntentScope scope, WorkloadClaimFence fence, PipelineRunAttempt attempt, Instant at) {
            return pending.compute(scope.pipelineId(), (id, prior) -> {
                boolean same = prior != null && prior.matches(scope, fence, attempt);
                if (same && prior.evidence().at() != null) return prior;
                return new Fact(scope, fence, attempt.attemptId(), new Evidence(at == null || same, at));
            }).evidence().at();
        }

        Evidence evidence(PipelineIntentScope scope, WorkloadClaimFence fence, PipelineRunAttempt attempt) {
            var fact = pending.get(scope.pipelineId());
            return fact != null && fact.matches(scope, fence, attempt) ? fact.evidence() : Evidence.NONE;
        }

        void committed(PipelineIntentScope scope, WorkloadClaimFence fence, PipelineRunAttempt attempt) {
            pending.computeIfPresent(scope.pipelineId(), (id, fact) -> fact.matches(scope, fence, attempt) ? null : fact);
        }

        void retain(java.util.Set<String> pipelineIds) {
            pending.keySet().retainAll(pipelineIds);
        }
    }

    static Document document(PipelineRunAttempt attempt) {
        var doc = new Document("operationId", attempt.operationId().toString())
                .append(ATTEMPT_ID, attempt.attemptId().toString())
                .append("retryCount", attempt.retryCount())
                .append("startedAt", attempt.startedAt().toEpochMilli())
                .append("stoppedAfterFailure", attempt.stoppedAfterFailure())
                .append("tracksStartup", attempt.tracksStartup())
                .append("sourceType", attempt.dimensions().sourceType())
                .append("connectorType", attempt.dimensions().connectorType())
                .append("pipelineType", attempt.dimensions().pipelineType());
        if (attempt.analyticsActorId() != null) {
            doc.append("analyticsActorId", attempt.analyticsActorId());
        }
        return doc;
    }

    static Document mapping(PipelineRunAttempt attempt, long generation, long revision) {
        return new Document(FIELD, document(attempt)).append("stateGeneration", generation)
                .append(INTENT_REVISION, revision);
    }

    static Document mappingFor(Document mapping, PipelineIntentSnapshot intent) {
        if (mapping == null || intent == null || intent.deleted()
                || !(mapping.get(FIELD) instanceof Document analytics)
                || !Long.valueOf(intent.scope().stateGeneration()).equals(analytics.get("stateGeneration"))
                || !Long.valueOf(intent.intentRevision()).equals(analytics.get(INTENT_REVISION))) return null;
        return analytics;
    }

    static PipelineIntentSnapshot attach(Document mapping, PipelineIntentSnapshot intent) {
        var analytics = mappingFor(mapping, intent);
        if (analytics == null) return intent;
        return new PipelineIntentSnapshot(intent.scope(), intent.intentRevision(), intent.desired(), decode(analytics), intent.startAdmission());
    }

    // The actuation read already has this revision's mapping. Never refetch CONFIG on a Start callback.
    static PipelineIntentSnapshot forActuation(Document mapping, PipelineIntentSnapshot intent) {
        var snapshot = attach(mapping, intent);
        var attempt = snapshot.runAttempt();
        if (attempt == null || attempt.stoppedAfterFailure() || attempt.dimensions().sourceType() != null
                || mapping == null || !(mapping.get("connectorBindings") instanceof Document bindings)) return snapshot;
        var dimensions = publishedSources(bindings, snapshot, attempt.dimensions().pipelineType());
        if (dimensions == null || dimensions.sourceType() == null) return snapshot;
        var captured = new PipelineRunAttempt(attempt.operationId(), attempt.attemptId(), attempt.retryCount(),
                attempt.startedAt(), false, dimensions, attempt.analyticsActorId(), attempt.tracksStartup());
        return new PipelineIntentSnapshot(snapshot.scope(), snapshot.intentRevision(), snapshot.desired(), captured,
                snapshot.startAdmission());
    }

    // This projection is only for labels. Do not rebuild every artifact, note and handoff on each pass.
    private static PipelineRunAttempt.Dimensions publishedSources(Document row, PipelineIntentSnapshot intent, String pipelineType) {
        if (!Integer.valueOf(1).equals(row.get("formatVersion"))
                || !Long.valueOf(intent.intentRevision()).equals(row.get("effectiveIntentRevision"))
                || !MongoPipelinePreparationFacts.scope(intent.scope()).equals(row.get("scope"))
                || !published(row.get("handoff"), intent.intentRevision())
                || !(row.get("effective") instanceof java.util.List<?> effective)) return null;
        return PipelineRunAttempt.Dimensions.sources(effective.stream()
                .filter(Document.class::isInstance).map(Document.class::cast)
                .filter(value -> PipelineNode.Purpose.CAPTURE.name().equals(value.get("purpose")))
                .map(value -> value.get("connectorId")).filter(String.class::isInstance).map(String.class::cast), pipelineType);
    }

    private static boolean published(Object handoff, long revision) {
        return handoff == null || handoff instanceof Document row
                && ConnectorRunBindings.Phase.PUBLISHED.name().equals(row.get("phase"))
                && Long.valueOf(revision).equals(row.get(INTENT_REVISION));
    }

    /** Optional telemetry must never make the operational record unreadable. */
    static PipelineRunAttempt decode(Document row) {
        if (!(row.get(FIELD) instanceof Document attempt)) return null;
        try {
            String operation = attempt.getString("operationId");
            String execution = attempt.getString(ATTEMPT_ID);
            if (operation == null || operation.length() != 36 || execution == null || execution.length() != 36) return null;
            UUID operationId = UUID.fromString(operation);
            UUID attemptId = UUID.fromString(execution);
            if (!operation.equals(operationId.toString()) || !execution.equals(attemptId.toString())) return null;
            long startedAt = attempt.getLong("startedAt");
            if (startedAt < 0) return null;
            return new PipelineRunAttempt(operationId, attemptId, attempt.getInteger("retryCount"),
                    Instant.ofEpochMilli(startedAt), attempt.getBoolean("stoppedAfterFailure"),
                    new PipelineRunAttempt.Dimensions(category(attempt.get("sourceType")), category(attempt.get("connectorType")),
                            category(attempt.get("pipelineType"))),
                    actorId(attempt.get("analyticsActorId")), Boolean.TRUE.equals(attempt.get("tracksStartup")));
        } catch (IllegalArgumentException | NullPointerException | ClassCastException malformed) {
            return null;
        }
    }

    private static String actorId(Object stored) {
        return stored instanceof String value ? PipelineRunAttempt.sanitizeActorId(value) : null;
    }

    private static String category(Object stored) {
        return stored instanceof String value && value.length() <= 32 && CATEGORY.matcher(value).matches() ? value : null;
    }
    // Only the scoped progress writer may set this fact. It belongs to an attempt, not a pipeline lifetime.
    static final String START_PROOF = "analyticsEngineRunning";
    static Instant confirmedAt(Document state, PipelineRunAttempt attempt) {
        if (attempt == null || state == null || !(state.get(START_PROOF) instanceof Document proof)
                || !attempt.attemptId().toString().equals(proof.get(ATTEMPT_ID))
                || !(proof.get("observedMillis") instanceof Long millis)) return null;
        return Instant.ofEpochMilli(millis);
    }

    record Evidence(boolean local, Instant at) {
        static final Evidence NONE = new Evidence(false, null);
        boolean needsProgress() { return !local || at == null; }
    }

    static void writeTerminalProof(Document terminal, Document current, PipelineRunAttempt attempt, boolean completed,
            Instant at, Evidence observed) {
        // Without an attempt there is no startup evidence to attach to this checkpoint.
        if (attempt == null) return;
        var confirmed = confirmedAt(current, attempt);
        if (confirmed == null) confirmed = observed.at();
        // A completed bounded job ran, even when no RUNNING sample survived.
        if (confirmed == null && completed) confirmed = at;
        // A clock offset cannot reverse event order or erase positive proof of RUNNING.
        if (confirmed != null && confirmed.isAfter(at)) confirmed = at;
        boolean inherited = !observed.local() && StateJson.of(PipelineState.RUNNING).equals(current.get("stateJson"));
        terminal.append("failurePhase", startupPhase(confirmed, attempt, inherited));
        if (confirmed != null) terminal.append("startedRunningMillis", confirmed.toEpochMilli());
    }

    private static String startupPhase(Instant confirmed, PipelineRunAttempt attempt, boolean inherited) {
        if (confirmed != null) return "running";
        return attempt.tracksStartup() && !inherited ? "starting" : "unknown";
    }

    static MongoCacheDomain.PipelineTerminalAnalytics terminalEvidence(PipelineRunAttempt attempt,
            String errorCode, Document terminal) {
        String phase = terminal != null && terminal.get("failurePhase") instanceof String p
                && (p.equals("running") || p.equals("starting")) ? p : "unknown";
        var runningAt = terminal != null && terminal.get("startedRunningMillis") instanceof Long millis
                ? java.time.Instant.ofEpochMilli(millis) : null;
        return new MongoCacheDomain.PipelineTerminalAnalytics(attempt, errorCode, phase, runningAt);
    }

    static Document terminal(PipelineRunAttempt attempt, long epoch, WorkloadClaimFence claim) {
        return new Document(FIELD, document(attempt)).append("epoch", epoch)
                .append("claimGeneration", claim.claimGeneration()).append("executionGeneration", claim.executionGeneration());
    }

    static PipelineRunAttempt terminal(Document checkpoint, Document claim, long epoch) {
        if (!(checkpoint.get(TERMINAL_FIELD) instanceof Document terminal)
                || !Long.valueOf(epoch).equals(terminal.get("epoch"))
                || !claim.getLong("executionGeneration").equals(terminal.get("executionGeneration"))
                || !(terminal.get("claimGeneration") instanceof Long generation)
                || generation < 1 || generation > claim.getLong("claimGeneration")) return null;
        return decode(terminal);
    }
}
