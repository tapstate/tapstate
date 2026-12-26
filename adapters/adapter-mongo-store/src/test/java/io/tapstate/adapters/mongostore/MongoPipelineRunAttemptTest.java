package io.tapstate.adapters.mongostore;

import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.spi.store.ConnectorRunBindings;
import io.tapstate.spi.store.PipelineIntentSnapshot;
import io.tapstate.spi.store.PipelineRunAttempt;
import io.tapstate.spi.store.RequiredNoteOwner;
import io.tapstate.spi.store.RequiredNoteScope;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import org.bson.Document;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class MongoPipelineRunAttemptTest {
    private static final Instant AT = Instant.parse("2026-12-15T00:00:00Z");
    private static final String ACTOR_A = "67f123456789abcdef012345";
    private static final String ACTOR_B = "67f123456789abcdef012346";

    @Test
    void encodesDecodesAndIsolatesRetriesByConsentedActor() {
        var initial = PipelineRunAttempt.started(AT, null,
                new PipelineRunAttempt.Dimensions("mongodb", "mongodb", "view"), ACTOR_A);
        assertThat(initial.analyticsActorId()).isEqualTo(ACTOR_A);

        var row = new Document(MongoPipelineRunAttempt.FIELD, MongoPipelineRunAttempt.document(initial));
        var decoded = MongoPipelineRunAttempt.decode(row);
        assertThat(decoded).isEqualTo(initial);
        assertThat(decoded.analyticsActorId()).isEqualTo(ACTOR_A);

        var sameActorRetry = PipelineRunAttempt.started(AT.plusSeconds(10), initial.afterFailedStop(),
                initial.dimensions(), ACTOR_A);
        assertThat(sameActorRetry.operationId()).isEqualTo(initial.operationId());
        assertThat(sameActorRetry.retryCount()).isEqualTo(1);
        assertThat(sameActorRetry.analyticsActorId()).isEqualTo(ACTOR_A);

        var differentActorRetry = PipelineRunAttempt.started(AT.plusSeconds(20), initial.afterFailedStop(),
                initial.dimensions(), ACTOR_B);
        assertThat(differentActorRetry.operationId()).isNotEqualTo(initial.operationId());
        assertThat(differentActorRetry.retryCount()).isZero();
        assertThat(differentActorRetry.analyticsActorId()).isEqualTo(ACTOR_B);

        var unconsented = PipelineRunAttempt.started(AT, null, PipelineRunAttempt.Dimensions.EMPTY, "not-hex");
        assertThat(unconsented.analyticsActorId()).isNull();
        var unconsentedDoc = MongoPipelineRunAttempt.document(unconsented);
        assertThat(unconsentedDoc.containsKey("analyticsActorId")).isFalse();
        assertThat(MongoPipelineRunAttempt.decode(new Document(MongoPipelineRunAttempt.FIELD, unconsentedDoc)))
                .isEqualTo(unconsented);
    }

    @Test void theActuationSnapshotCapturesOnlyMatchingPublishedSourcesWithoutChangingTheSavedAttempt() {
        var scope = new PipelineIntentScope("cluster", 1, "cache", "orders", 1);
        var intent = new PipelineIntentSnapshot(scope, 4, new DesiredState("orders", PipelineState.RUNNING, "a".repeat(64)));
        var attempt = PipelineRunAttempt.started(AT, null);
        var purpose = PipelineNode.Purpose.CAPTURE;
        var owner = RequiredNoteOwner.forNode(1, new PipelineNode("orders", "source"), purpose, 1);
        var source = new ConnectorRunBindings.Binding("source", purpose, "mongodb-atlas", "1", "a".repeat(64),
                new RequiredNoteScope(owner, 1), null, null);
        var bindings = new ConnectorRunBindings(scope, 4, List.of(source), null);
        var row = new Document("_id", "orders").append("stateGeneration", 1L)
                .append("runAnalytics", MongoPipelineRunAttempt.mapping(attempt, 1, 4))
                .append("connectorBindings", MongoPipelineStateMappings.connectorBindings(bindings));
        var captured = MongoPipelineRunAttempt.forActuation(row, intent).runAttempt();
        assertThat(captured.dimensions()).isEqualTo(new PipelineRunAttempt.Dimensions("mongodb", "mongodb-atlas", null));
        assertThat(captured.attemptId()).isEqualTo(attempt.attemptId());
        assertThat(MongoPipelineRunAttempt.decode(row.get("runAnalytics", Document.class))).isEqualTo(attempt);

        var published = new ConnectorRunBindings(scope, 4, List.of(source),
                new ConnectorRunBindings.Handoff(4, ConnectorRunBindings.Phase.PUBLISHED, List.of(source), List.of()));
        var current = MongoPipelineStateMappings.connectorBindings(published);
        row.put("connectorBindings", current);
        assertThat(MongoPipelineRunAttempt.forActuation(row, intent).runAttempt()).isEqualTo(captured);
        current.get("handoff", Document.class).put("phase", "PREPARED");
        assertThat(MongoPipelineRunAttempt.forActuation(row, intent).runAttempt()).isEqualTo(attempt);
        current.put("handoff", null);
        current.get("scope", Document.class).put("cacheIncarnation", "other");
        assertThat(MongoPipelineRunAttempt.forActuation(row, intent).runAttempt()).isEqualTo(attempt);
        var pending = new ConnectorRunBindings(scope, 3, List.of(source),
                new ConnectorRunBindings.Handoff(4, ConnectorRunBindings.Phase.REQUESTED, List.of(), List.of()));
        row.put("connectorBindings", MongoPipelineStateMappings.connectorBindings(pending));
        assertThat(MongoPipelineRunAttempt.forActuation(row, intent).runAttempt()).isEqualTo(attempt);
        row.put("connectorBindings", MongoPipelineStateMappings.connectorBindings(new ConnectorRunBindings(scope, 5, List.of(source), null)));
        assertThat(MongoPipelineRunAttempt.forActuation(row, intent).runAttempt()).isEqualTo(attempt);
        row.put("connectorBindings", new Document("invalid", true));
        assertThat(MongoPipelineRunAttempt.forActuation(row, intent).runAttempt()).isEqualTo(attempt);
        row.get("runAnalytics", Document.class).put("intentRevision", 5L);
        assertThat(MongoPipelineRunAttempt.forActuation(row, intent).runAttempt()).isNull();
    }

    @Test void aCheckpointWithoutAnAttemptCannotIdentifyAStartupOutcome() {
        var terminal = new Document();
        MongoPipelineRunAttempt.writeTerminalProof(terminal, new Document(), null, false, AT, MongoPipelineRunAttempt.Evidence.NONE);
        assertThat(MongoPipelineRunAttempt.terminalEvidence(null, null, terminal))
                .isEqualTo(new MongoCacheDomain.PipelineTerminalAnalytics(null, null, "unknown", null));
    }

    @Test void aVerifiedAdvanceMovesOnlyTheMatchingPendingAdmission() {
        var observations = new MongoPipelineRunAttempt.Observations();
        var scope = new PipelineIntentScope("cluster", 1, "cache", "orders", 1);
        var original = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, "orders"),
                new WorkloadOwner("node", "boot"), 1, 0, 3);
        var aligned = new WorkloadClaimFence(original.key(), original.owner(), 1, 0, 4);
        var submitted = new WorkloadClaimFence(original.key(), original.owner(), 1, 1, 4);
        var attempt = PipelineRunAttempt.started(AT, null);
        var retry = PipelineRunAttempt.started(AT.plusSeconds(1), attempt);
        assertThat(observations.evidence(scope, aligned, attempt).local()).isFalse();
        observations.observe(scope, original, attempt, null);
        assertThat(observations.evidence(scope, aligned, retry).local()).isFalse();
        assertThat(observations.evidence(scope, aligned, attempt).local()).isTrue();
        assertThat(observations.evidence(scope, submitted, attempt)).isEqualTo(new MongoPipelineRunAttempt.Evidence(true, null));
        for (var other : List.of(
                new WorkloadClaimFence(original.key(), new WorkloadOwner("node", "new-boot"), 1, 1, 4),
                new WorkloadClaimFence(original.key(), original.owner(), 2, 1, 4),
                new WorkloadClaimFence(original.key(), original.owner(), 1, 2, 4),
                new WorkloadClaimFence(original.key(), original.owner(), 1, 1, 2))) {
            assertThat(observations.evidence(scope, other, attempt).local()).isFalse();
        }
        observations.observe(scope, submitted, attempt, AT);
        var later = new WorkloadClaimFence(original.key(), original.owner(), 1, 2, 4);
        assertThat(observations.evidence(scope, submitted, attempt).at()).isEqualTo(AT);
        assertThat(observations.evidence(scope, later, attempt).local()).isFalse();
    }

    @Test void unrelatedPipelinesCannotEvictAnUncommittedEngineObservation() {
        var observations = new MongoPipelineRunAttempt.Observations();
        var scope = new PipelineIntentScope("cluster", 1, "cache", "orders", 1);
        var fence = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, "orders"),
                new WorkloadOwner("node", "boot"), 1, 2, 3);
        var attempt = PipelineRunAttempt.started(AT, null);
        observations.observe(scope, fence, attempt, AT);
        for (int index = 0; index < 2048; index++) {
            var other = new PipelineIntentScope("cluster", 1, "cache", "other-" + index, 1);
            observations.observe(other, fence, PipelineRunAttempt.started(AT, null), AT);
        }
        assertThat(observations.evidence(scope, fence, attempt).at()).isEqualTo(AT);
        var retry = PipelineRunAttempt.started(AT.plusSeconds(1), attempt);
        observations.observe(scope, fence, retry, AT.plusSeconds(2));
        observations.committed(scope, fence, attempt);
        assertThat(observations.evidence(scope, fence, retry).at()).isEqualTo(AT.plusSeconds(2));
        observations.committed(scope, fence, retry);
        assertThat(observations.evidence(scope, fence, retry).at()).isNull();
        observations.observe(scope, fence, retry, AT.plusSeconds(3));
        observations.retain(java.util.Set.of());
        assertThat(observations.evidence(scope, fence, retry).at()).isNull();
    }

    @Test void aRestartCannotInferStartupFailureFromMissingProofOnARunningCheckpoint() {
        var attempt = PipelineRunAttempt.started(AT, null);
        var checkpoint = new Document("stateJson", "RUNNING");
        var terminal = new Document();
        MongoPipelineRunAttempt.writeTerminalProof(terminal, checkpoint, attempt, false, AT.plusSeconds(2), MongoPipelineRunAttempt.Evidence.NONE);
        assertThat(MongoPipelineRunAttempt.terminalEvidence(attempt, "x", terminal))
                .isEqualTo(new MongoCacheDomain.PipelineTerminalAnalytics(attempt, "x", "unknown", null));
        checkpoint.put(MongoPipelineRunAttempt.START_PROOF, new Document("attemptId", attempt.attemptId().toString())
                .append("observedMillis", AT.plusSeconds(1).toEpochMilli()));
        MongoPipelineRunAttempt.writeTerminalProof(terminal, checkpoint, attempt, false, AT.plusSeconds(2), MongoPipelineRunAttempt.Evidence.NONE);
        assertThat(MongoPipelineRunAttempt.terminalEvidence(attempt, "x", terminal))
                .isEqualTo(new MongoCacheDomain.PipelineTerminalAnalytics(attempt, "x", "running", AT.plusSeconds(1)));
    }

    @Test void clockSkewCannotPlaceStartupAfterTheTerminalEvent() {
        var attempt = PipelineRunAttempt.started(AT.minusSeconds(1), null);
        var current = new Document(MongoPipelineRunAttempt.START_PROOF,
                new Document("attemptId", attempt.attemptId().toString()).append("observedMillis", AT.plusSeconds(1).toEpochMilli()));
        var terminal = new Document();
        MongoPipelineRunAttempt.writeTerminalProof(terminal, current, attempt, false, AT, MongoPipelineRunAttempt.Evidence.NONE);
        assertThat(MongoPipelineRunAttempt.terminalEvidence(attempt, "x", terminal))
                .isEqualTo(new MongoCacheDomain.PipelineTerminalAnalytics(attempt, "x", "running", AT));
    }

    @Test void terminalProofStaysWithItsAttemptAndHandlesOlderCheckpoints() {
        var attempt = PipelineRunAttempt.started(AT, null);
        var retry = PipelineRunAttempt.started(AT.plusSeconds(4), attempt);
        var actual = AT.plusSeconds(1);
        var known = new Document(MongoPipelineRunAttempt.START_PROOF, new Document("attemptId", attempt.attemptId().toString())
                .append("observedMillis", actual.toEpochMilli()));
        var terminal = new Document();
        MongoPipelineRunAttempt.writeTerminalProof(terminal, known, attempt, false, AT.plusSeconds(3), MongoPipelineRunAttempt.Evidence.NONE);
        assertThat(MongoPipelineRunAttempt.terminalEvidence(attempt, "x", terminal))
                .isEqualTo(new MongoCacheDomain.PipelineTerminalAnalytics(attempt, "x", "running", actual));
        terminal = new Document();
        MongoPipelineRunAttempt.writeTerminalProof(terminal, known, retry, false, AT.plusSeconds(5), MongoPipelineRunAttempt.Evidence.NONE);
        assertThat(MongoPipelineRunAttempt.terminalEvidence(retry, "x", terminal))
                .isEqualTo(new MongoCacheDomain.PipelineTerminalAnalytics(retry, "x", "starting", null));

        var serialized = MongoPipelineRunAttempt.document(retry);
        serialized.remove("tracksStartup");
        var legacy = MongoPipelineRunAttempt.decode(new Document(MongoPipelineRunAttempt.FIELD, serialized));
        assertThat(legacy.tracksStartup()).isFalse();
        terminal = new Document();
        MongoPipelineRunAttempt.writeTerminalProof(terminal, new Document(), legacy, false, AT, MongoPipelineRunAttempt.Evidence.NONE);
        assertThat(MongoPipelineRunAttempt.terminalEvidence(legacy, null, terminal).failurePhase()).isEqualTo("unknown");
        assertThat(MongoPipelineRunAttempt.terminalEvidence(legacy, null, null).failurePhase()).isEqualTo("unknown");
        var corrupt = new Document("failurePhase", "other").append("startedRunningMillis", "bad");
        assertThat(MongoPipelineRunAttempt.terminalEvidence(legacy, null, corrupt).startedRunningAt()).isNull();
        MongoPipelineRunAttempt.writeTerminalProof(terminal, new Document(), legacy, true, AT.plusSeconds(6), MongoPipelineRunAttempt.Evidence.NONE);
        assertThat(MongoPipelineRunAttempt.terminalEvidence(legacy, null, terminal).startedRunningAt()).isEqualTo(AT.plusSeconds(6));
        assertThat(MongoPipelineRunAttempt.confirmedAt(known, null)).isNull();
        known.get(MongoPipelineRunAttempt.START_PROOF, Document.class).remove("observedMillis");
        assertThat(MongoPipelineRunAttempt.confirmedAt(known, attempt)).isNull();
    }

}
