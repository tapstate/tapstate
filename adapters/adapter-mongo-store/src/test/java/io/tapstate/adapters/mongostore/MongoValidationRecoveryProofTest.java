package io.tapstate.adapters.mongostore;

import com.mongodb.ReadConcern;
import com.mongodb.ReadPreference;
import com.mongodb.client.ClientSession;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.result.UpdateResult;
import io.tapstate.core.alerting.ValidationFaultEvidence;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.ValidationMode;
import io.tapstate.core.validation.ValidationOwner;
import io.tapstate.core.validation.ValidationRunIdentity;
import io.tapstate.core.validation.ValidationRunState;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.ValidationClaims;
import io.tapstate.spi.store.ValidationControlStore;
import io.tapstate.spi.store.ValidationReportAdmission;
import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.UUID;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class MongoValidationRecoveryProofTest {
    private static final UUID GENERATION = UUID.fromString("002f66e8-7743-4472-98ec-00e21c56b0fc");
    private static final CacheBusinessScope SCOPE = new CacheBusinessScope("cluster", 3, "cache");
    private static final ValidationReportAdmission.Task TASK =
            new ValidationReportAdmission.Task("cluster", "pipeline", "task", GENERATION);
    private static final ValidationFaultEvidence.Task ALERT_TASK =
            new ValidationFaultEvidence.Task("pipeline", "task", GENERATION, "TS0300007");
    private static final ValidationReportAdmission.Start START = start(ValidationMode.FULL);
    private static final ValidationControlStore.Run RUN = new ValidationControlStore.Run(START.run(), 1, START, null);
    private static final Instant END = Instant.parse("2026-10-01T09:00:00.324Z");
    private static final MongoValidationControlStore.HandoffEvidence UNKNOWN =
            new MongoValidationControlStore.HandoffEvidence(null, null, false, false);
    private static final MongoValidationControlStore.HandoffEvidence FENCED =
            new MongoValidationControlStore.HandoffEvidence(null, null, true, false);

    @Test
    void faultRecoveryFloorRequiresAnExactPrimaryReadAndTheOriginalScheduleRevision() {
        var fixture = new Fixture();
        var guard = mock(Runnable.class);
        var admission = new MongoValidationAdmissionStore(fixture.client, fixture.database, "cluster", guard);
        var full = new Document("nextStartSequence", 2L).append("permission",
                new Document("sequence", 1L).append("phase", "CLOSED")
                        .append("identity", MongoValidationAdmissionStore.identity(START)));
        when(fixture.read.first()).thenReturn(taskRow().append("modes", new Document("full", full)));

        assertThat(admission.fullRecoveryFloor(TASK, 6L)).contains(2L);
        assertThat(admission.fullRecoveryFloor(TASK, null)).contains(2L);
        assertThat(admission.fullRecoveryFloor(TASK, 5L)).isEmpty();
        verify(fixture.collection, times(3)).withReadPreference(ReadPreference.primary());
        verify(fixture.collection, times(3)).withReadConcern(ReadConcern.LINEARIZABLE);
        verify(fixture.read, times(3)).maxTime(2, java.util.concurrent.TimeUnit.SECONDS);
        verify(guard, times(6)).run();
    }

    @ParameterizedTest
    @ValueSource(strings = {"missing", "retired", "unknown-state", "recreated"})
    void aMissingClosedOrReplacedTaskNeverAuthorizesFaultRecovery(String rowState) {
        var fixture = new Fixture();
        var admission = new MongoValidationAdmissionStore(fixture.client, fixture.database, "cluster", () -> {});
        var row = switch (rowState) {
            case "missing" -> null;
            case "retired" -> taskRow().append("closed", true);
            case "unknown-state" -> taskRow().append("closed", "false");
            default -> taskRow().append("taskGeneration", "replacement");
        };
        when(fixture.read.first()).thenReturn(row);

        assertThat(admission.fullRecoveryFloor(TASK, null)).isEmpty();
        assertThat(MongoValidationAdmissionStore.currentAlertTask(
                fixture.database, fixture.session, "cluster", ALERT_TASK)).isFalse();
    }

    @Test
    void aForeignClusterIsRefusedBeforeReadingAndAnUnreadableFullLedgerHasNoFloor() {
        var fixture = new Fixture();
        var guard = mock(Runnable.class);
        var admission = new MongoValidationAdmissionStore(fixture.client, fixture.database, "cluster", guard);
        var foreign = new ValidationReportAdmission.Task("foreign", TASK.pipelineId(), TASK.taskId(), GENERATION);
        assertThat(admission.fullRecoveryFloor(foreign, 6L)).isEmpty();
        verifyNoInteractions(guard);
        verify(fixture.collection, never()).withReadConcern(any());

        when(fixture.read.first()).thenReturn(taskRow());
        assertThat(MongoValidationAdmissionStore.currentAlertTask(
                fixture.database, fixture.session, "cluster", ALERT_TASK)).isTrue();
        assertUnreadable(() -> admission.fullRecoveryFloor(TASK, null), "mode");
    }

    @ParameterizedTest
    @ValueSource(strings = {"foreign-scope", "wrong-row-key", "different-permission", "different-run",
            "missing-retired", "retired-active", "invalid-required", "invalid-time"})
    void terminalProofRefusesCorruptOrSubstitutedRunEvidence(String mismatch) {
        var fixture = new Fixture();
        var row = runRow(ValidationRunState.COMPLETED).append("successHandoffRequired", true);
        String field = switch (mismatch) {
            case "foreign-scope" -> { row.put("scope", new Document("clusterId", "foreign")); yield "handoff-original-run"; }
            case "wrong-row-key" -> { row.put("_id", new Document("other", "run")); yield "handoff-original-run"; }
            case "different-permission" -> {
                row.get("admission", Document.class).put("commandId", "another-command");
                yield "handoff-original-run";
            }
            case "different-run" -> {
                row.get("identity", Document.class).put("runId", "replacement-run");
                yield "run-identity";
            }
            case "missing-retired" -> { row.remove("retired"); yield "handoff-original-run"; }
            case "retired-active" -> { row.put("state", ValidationRunState.RUNNING.name()); yield "handoff-retired-state"; }
            case "invalid-required" -> { row.put("successHandoffRequired", false); yield "success-handoff-required"; }
            default -> { row.put("endedAt", "not-original-time"); yield "terminal-time"; }
        };
        when(fixture.read.first()).thenReturn(row);

        assertUnreadable(() -> fixture.evidence(true), field);
    }

    @Test
    void completionProofKeepsItsOriginalRetirementAndDoesNotInventMissingEvidence() {
        var fixture = new Fixture();
        fixture.findOn(fixture.collectionFor(SystemCollections.CACHE_WORKLOAD_CLAIMS));
        when(fixture.read.first()).thenReturn(runRow(ValidationRunState.RUNNING).append("retired", false),
                runRow(ValidationRunState.COMPLETED).append("successHandoffRequired", true),
                runRow(ValidationRunState.FAILED), null, null, null);

        assertThat(fixture.evidence(false)).isEqualTo(UNKNOWN);
        assertThat(fixture.evidence(true)).isEqualTo(
                new MongoValidationControlStore.HandoffEvidence(ValidationRunState.COMPLETED, END, false, true));
        assertThat(fixture.evidence(true)).isEqualTo(
                new MongoValidationControlStore.HandoffEvidence(ValidationRunState.FAILED, END, false, false));
        assertThat(fixture.evidence(false)).isEqualTo(UNKNOWN);
        assertThat(fixture.evidence(true)).isEqualTo(UNKNOWN);
    }

    @Test
    void aMissingRunIsFencedByNewerClaimOrExecutionGenerationRatherThanLeaseExpiry() {
        var fixture = new Fixture();
        var claims = fixture.collectionFor(SystemCollections.CACHE_WORKLOAD_CLAIMS);
        var reading = fixture.findOn(claims);
        when(reading.first()).thenReturn(claim(START.run().owner().claimGeneration(), 0),
                claim(START.run().owner().claimGeneration() + 1, 0),
                claim(START.run().owner().claimGeneration(), START.run().owner().executionGeneration() + 1));
        assertThat(fixture.evidence(true)).isEqualTo(UNKNOWN);
        assertThat(fixture.evidence(true)).isEqualTo(FENCED);
        assertThat(fixture.evidence(true)).isEqualTo(FENCED);
    }

    @Test
    void onlyTheExactCompletedRetirementCanReleaseTheHandoffRequirement() {
        var fixture = new Fixture();
        var row = runRow(ValidationRunState.COMPLETED);
        when(fixture.read.first()).thenReturn(null, row, row);
        assertThat(fixture.release(END)).isTrue();
        assertThat(fixture.release(END)).isTrue();
        verify(fixture.collection, never()).updateOne(same(fixture.session), any(Bson.class), any(Bson.class));

        when(fixture.read.first()).thenReturn(row, row);
        assertUnreadable(() -> fixture.release(END.plusMillis(1)), "completed-handoff-retirement");

        row.append("successHandoffRequired", true);
        when(fixture.read.first()).thenReturn(row);
        var filter = new Document("_id", row.get("_id")).append("scope", row.get("scope"))
                .append("identity", row.get("identity")).append("admission", row.get("admission"))
                .append("retired", true).append("state", ValidationRunState.COMPLETED.name())
                .append("endedAt", END.toString()).append("successHandoffRequired", true);
        var update = new Document("$unset", new Document("successHandoffRequired", 1));
        when(fixture.collection.updateOne(fixture.session, filter, update))
                .thenReturn(UpdateResult.acknowledged(0, 0L, null), UpdateResult.acknowledged(1, 1L, null));
        assertThat(fixture.release(END)).isFalse();
        assertThat(fixture.release(END)).isTrue();
    }

    @Test
    void foreignOrIncrementalStartsCannotReadFullHandoffEvidence() {
        var fixture = new Fixture();
        assertThatThrownBy(() -> MongoValidationControlStore.handoffEvidence(fixture.session, fixture.database,
                new CacheBusinessScope("foreign", 3, "cache"), START, true))
                .isInstanceOfSatisfying(TapstateException.class, e -> assertThat(e.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
        assertThatThrownBy(() -> MongoValidationControlStore.handoffEvidence(fixture.session, fixture.database,
                SCOPE, start(ValidationMode.INCREMENTAL), true)).isInstanceOf(TapstateException.class);
        verifyNoInteractions(fixture.read);
    }

    private static void assertUnreadable(Runnable action, String field) {
        assertThatThrownBy(action::run).isInstanceOfSatisfying(TapstateException.class, e -> {
            assertThat(e.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
            assertThat(e.args()).containsEntry("field", field);
        });
    }

    private static Document claim(long generation, long execution) {
        var key = ValidationClaims.key(TASK.clusterId(), TASK.pipelineId());
        var row = new Document("_id", MongoWorkloadClaimStore.id(key)).append("clusterId", key.clusterId())
                .append("resourceType", key.type().name()).append("resourceId", key.resourceId())
                .append("ownerNodeId", "other").append("ownerBootId", "other-boot")
                .append("claimGeneration", generation).append("executionGeneration", execution)
                .append("topologyRevision", 1L).append("leaseUntil", Date.from(END.minusSeconds(900)));
        if (execution > 0) row.append("contextExecutionGeneration", execution).append("executionClaimGeneration", generation)
                .append("executionNodeIds", List.of("other")).append("failureClaimGeneration", 0L)
                .append("failureAfterMemberLoss", false);
        return row;
    }

    private static Document taskRow() {
        return new Document("closed", false).append("taskGeneration", GENERATION.toString()).append("revision", 6L);
    }

    private static Document runRow(ValidationRunState state) {
        return new Document("_id", MongoValidationControlStore.runId(RUN))
                .append("scope", MongoValidationControlStore.scope(SCOPE))
                .append("identity", MongoValidationControlStore.identity(RUN))
                .append("admission", MongoValidationAdmissionStore.identity(START)).append("formatVersion", 2)
                .append("state", state.name()).append("endedAt", END.toString()).append("retired", true);
    }

    private static ValidationReportAdmission.Start start(ValidationMode mode) {
        var owner = new ValidationOwner("cluster", "pipeline", "node", "boot", 2, 1, 1);
        return new ValidationReportAdmission.Start(TASK, 6, 1, "original-command",
                new ValidationRunIdentity(owner, TASK.taskId(), "original-run", mode, "b".repeat(64), 1, "rules"));
    }

    private static final class Fixture {
        final MongoClient client = mock(MongoClient.class);
        final MongoDatabase database = mock(MongoDatabase.class);
        final ClientSession session = mock(ClientSession.class);
        final MongoCollection<Document> collection = collectionFor(SystemCollections.VALIDATION_TASKS);
        final FindIterable<Document> read = findOn(collection);

        Fixture() {
            when(database.getCollection(SystemCollections.VALIDATION_RUNS.collectionName())).thenReturn(collection);
        }

        @SuppressWarnings("unchecked")
        MongoCollection<Document> collectionFor(SystemCollections name) {
            var mocked = (MongoCollection<Document>) mock(MongoCollection.class, RETURNS_SELF);
            when(database.getCollection(name.collectionName())).thenReturn(mocked);
            return mocked;
        }

        @SuppressWarnings("unchecked")
        FindIterable<Document> findOn(MongoCollection<Document> source) {
            var found = (FindIterable<Document>) mock(FindIterable.class, RETURNS_SELF);
            when(source.find(any(Bson.class))).thenReturn(found);
            when(source.find(eq(session), any(Bson.class))).thenReturn(found);
            return found;
        }

        MongoValidationControlStore.HandoffEvidence evidence(boolean observeMissingFence) {
            return MongoValidationControlStore.handoffEvidence(session, database, SCOPE, START, observeMissingFence);
        }

        boolean release(Instant at) {
            return MongoValidationControlStore.releaseHandoffRequirement(session, database, SCOPE, START, at);
        }
    }
}
