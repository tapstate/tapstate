package io.tapstate.adapters.mongostore;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.result.UpdateResult;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelineRetiredState;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class MongoCachePipelineRebuildsTest {
    private static final String CLUSTER = "cluster";
    private static final String CACHE = "cache";
    private static final String PIPELINE = "flow";
    private static final String HASH = "a".repeat(64);
    private static final String PREV_PREP = UUID.fromString("00000000-0000-0000-0000-000000000001").toString();
    private static final String GEN2_PREP = UUID.fromString("00000000-0000-0000-0000-000000000002").toString();
    private static final String GEN3_PREP = UUID.fromString("00000000-0000-0000-0000-000000000003").toString();
    private static final String GEN4_PREP = UUID.fromString("00000000-0000-0000-0000-000000000004").toString();
    private static final WorkloadOwner OWNER = new WorkloadOwner("node-1", "boot-1");
    private static final WorkloadClaimFence ISSUER = new WorkloadClaimFence(
            new WorkloadClaimKey(CLUSTER, WorkloadClaimType.NODE_SESSION, OWNER.nodeId()), OWNER, 1, 1, 1);

    @Test void requirePriorMarkerReturnsFalseWhenAbsentAndTrueForMatchingCurrentScope() {
        var gen2 = scope(2);
        var state = stateDoc(5L, 5L);
        var withoutMarker = claimRow(6L, 2L, GEN2_PREP, null, null);
        assertThat(MongoCachePipelineRebuilds.requirePriorMarker(withoutMarker, gen2, GEN2_PREP, state)).isFalse();

        var marker = rebuildMarker(scope(1), gen2, GEN2_PREP, PREV_PREP, 2L, 3L, claimFence(2L, 1L));
        var withMarker = claimRow(6L, 2L, GEN2_PREP, marker, null);
        assertThat(MongoCachePipelineRebuilds.requirePriorMarker(withMarker, gen2, GEN2_PREP, state)).isTrue();

        assertUnreadable(withMarker, gen2, GEN3_PREP, state);
    }

    @Test void requirePriorMarkerAcceptsValidPreRetirementLegacyMarkersAndRejectsInvalidOnes() {
        var gen1 = scope(1);
        var gen2 = scope(2);
        var gen3 = scope(3);
        var gen4 = scope(4);
        var state = stateDoc(10L, 10L);
        var markerGen2 = rebuildMarker(gen1, gen2, GEN2_PREP, PREV_PREP, 3L, 4L, claimFence(2L, 1L));
        var retiredGen2 = retiredState(gen2, GEN2_PREP, 5L, 6L, claimFence(4L, 1L));

        // Direct recreate after rebuild+retire: target == retired.scope() and preparationId matches.
        var rowGen3 = claimRow(6L, 2L, GEN3_PREP, markerGen2, retiredGen2);
        assertThat(MongoCachePipelineRebuilds.requirePriorMarker(rowGen3, gen3, GEN3_PREP, state)).isFalse();

        // Skipped unprepared intermediate generation: gen 2 retired, gen 3 deleted unprepared, gen 4 prepared.
        var rowGen4Skipped = claimRow(6L, 2L, GEN4_PREP, markerGen2, retiredGen2);
        assertThat(MongoCachePipelineRebuilds.requirePriorMarker(rowGen4Skipped, gen4, GEN4_PREP, state)).isFalse();

        // Multi-cycle delete+recreate: target generation < retired generation.
        var retiredGen3 = retiredState(gen3, GEN3_PREP, 7L, 8L, claimFence(5L, 2L));
        var rowGen4 = claimRow(7L, 2L, GEN4_PREP, markerGen2, retiredGen3);
        assertThat(MongoCachePipelineRebuilds.requirePriorMarker(rowGen4, gen4, GEN4_PREP, state)).isFalse();

        // Ordinary marker validation requires evidence of retirement for an earlier generation.
        assertUnreadable(claimRow(6L, 2L, GEN3_PREP, markerGen2, null), gen3, GEN3_PREP, state);
        // A recorded retirement that is not a document stays unreadable instead of being ignored.
        var badRetirement = new Document(claimRow(6L, 2L, GEN3_PREP, markerGen2, null))
                .append("pipelineRetirement", "not-a-doc");
        assertUnreadable(badRetirement, gen3, GEN3_PREP, state);
        var nullRetirement = new Document(claimRow(6L, 2L, GEN3_PREP, markerGen2, null))
                .append("pipelineRetirement", null);
        assertUnreadable(nullRetirement, gen3, GEN3_PREP, state);

        // Non-advancing generation, different business, or different pipeline in retirement.
        var wrongBusinessRetired = retiredState(new PipelineIntentScope(CLUSTER, 1, "other-cache", PIPELINE, 2),
                GEN2_PREP, 5L, 6L, claimFence(4L, 1L));
        assertUnreadable(claimRow(6L, 2L, GEN3_PREP, markerGen2, wrongBusinessRetired), gen3, GEN3_PREP, state);
        var wrongPipelineRetired = retiredState(new PipelineIntentScope(CLUSTER, 1, CACHE, "other", 2),
                GEN2_PREP, 5L, 6L, new WorkloadClaimFence(
                        new WorkloadClaimKey(CLUSTER, WorkloadClaimType.PIPELINE_ACTUATION, "other"), OWNER, 4L, 1L, 1));
        assertUnreadable(claimRow(6L, 2L, GEN3_PREP, markerGen2, wrongPipelineRetired), gen3, GEN3_PREP, state);
        assertUnreadable(claimRow(6L, 2L, GEN3_PREP, markerGen2, retiredGen3), gen3, GEN3_PREP, state);

        // Target mismatches retirement business or generation exceeds retired generation.
        var otherCacheMarker = rebuildMarker(
                new PipelineIntentScope(CLUSTER, 1, "other-cache", PIPELINE, 1),
                new PipelineIntentScope(CLUSTER, 1, "other-cache", PIPELINE, 2),
                GEN2_PREP, PREV_PREP, 3L, 4L, claimFence(2L, 1L));
        assertUnreadable(claimRow(6L, 2L, GEN3_PREP, otherCacheMarker, retiredGen2), gen3, GEN3_PREP, state);
        var futureTargetMarker = rebuildMarker(gen3, gen4, GEN4_PREP, GEN3_PREP, 3L, 4L, claimFence(2L, 1L));
        assertUnreadable(claimRow(6L, 2L, GEN3_PREP, futureTargetMarker, retiredGen2), gen3, GEN3_PREP, state);

        // Same target scope as retired but wrong preparationId.
        var wrongPrepMarker = rebuildMarker(gen1, gen2, GEN4_PREP, PREV_PREP, 3L, 4L, claimFence(2L, 1L));
        assertUnreadable(claimRow(6L, 2L, GEN3_PREP, wrongPrepMarker, retiredGen2), gen3, GEN3_PREP, state);

        // Monotonicity violations against retirement facts.
        var equalEpochMarker = rebuildMarker(gen1, gen2, GEN2_PREP, PREV_PREP, 5L, 4L, claimFence(2L, 1L));
        assertUnreadable(claimRow(6L, 2L, GEN3_PREP, equalEpochMarker, retiredGen2), gen3, GEN3_PREP, state);
        var equalFenceMarker = rebuildMarker(gen1, gen2, GEN2_PREP, PREV_PREP, 3L, 6L, claimFence(2L, 1L));
        assertUnreadable(claimRow(6L, 2L, GEN3_PREP, equalFenceMarker, retiredGen2), gen3, GEN3_PREP, state);
        var equalClaimGenMarker = rebuildMarker(gen1, gen2, GEN2_PREP, PREV_PREP, 3L, 4L, claimFence(4L, 1L));
        assertUnreadable(claimRow(6L, 2L, GEN3_PREP, equalClaimGenMarker, retiredGen2), gen3, GEN3_PREP, state);
        var higherExecGenMarker = rebuildMarker(gen1, gen2, GEN2_PREP, PREV_PREP, 3L, 4L, claimFence(2L, 2L));
        assertUnreadable(claimRow(6L, 2L, GEN3_PREP, higherExecGenMarker, retiredGen2), gen3, GEN3_PREP, state);

        // Corrupted retirement counters at or ahead of the live checkpoint or claim must be rejected.
        var retiredAtLiveEpoch = retiredState(gen2, GEN2_PREP, 10L, 6L, claimFence(4L, 1L));
        assertUnreadable(claimRow(6L, 2L, GEN3_PREP, markerGen2, retiredAtLiveEpoch), gen3, GEN3_PREP, state);
        var retiredAheadEpoch = retiredState(gen2, GEN2_PREP, 99L, 6L, claimFence(4L, 1L));
        assertUnreadable(claimRow(6L, 2L, GEN3_PREP, markerGen2, retiredAheadEpoch), gen3, GEN3_PREP, state);
        var retiredAtLiveFence = retiredState(gen2, GEN2_PREP, 5L, 10L, claimFence(4L, 1L));
        assertUnreadable(claimRow(6L, 2L, GEN3_PREP, markerGen2, retiredAtLiveFence), gen3, GEN3_PREP, state);
        var retiredAtLiveClaimGen = retiredState(gen2, GEN2_PREP, 5L, 6L, claimFence(6L, 1L));
        assertUnreadable(claimRow(6L, 2L, GEN3_PREP, markerGen2, retiredAtLiveClaimGen), gen3, GEN3_PREP, state);
        var retiredAheadExecGen = retiredState(gen2, GEN2_PREP, 5L, 6L, claimFence(4L, 3L));
        assertUnreadable(claimRow(6L, 2L, GEN3_PREP, markerGen2, retiredAheadExecGen), gen3, GEN3_PREP, state);
    }

    @ParameterizedTest
    @CsvSource({"preparationId, false", "preparationId, true",
            "previousPreparationId, false", "previousPreparationId, true"})
    void clearingValidationRetainsInvalidPreparationIdCause(String field, boolean wrongType) {
        var gen4 = scope(4);
        var marker = rebuildMarker(scope(2), scope(3), GEN3_PREP, GEN2_PREP,
                3L, 4L, claimFence(2L, 1L));
        Object invalidId = wrongType ? 8675309 : "invalid-uuid";
        marker.put(field, invalidId);
        var row = claimRow(7L, 2L, GEN4_PREP, marker, null);
        var before = row.toJson();
        var state = stateDoc(10L, 10L);
        var stateBefore = state.toJson();
        assertThatThrownBy(() -> MongoCachePipelineRebuilds.requirePriorMarkerForClearing(
                row, gen4, GEN4_PREP, state))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(failure.args()).containsExactlyInAnyOrderEntriesOf(
                            java.util.Map.of("id", PIPELINE, "field", "pipeline-rebuild"));
                    assertThat(row.toJson()).isEqualTo(before);
                    assertThat(state.toJson()).isEqualTo(stateBefore);
                    assertThat(failure.getMessage()).doesNotContain(invalidId.toString());
                    assertThat(failure.getCause()).isInstanceOf(IllegalArgumentException.class)
                            .hasMessage("Invalid UUID in rebuild marker field " + field);
                    assertThat(failure.getCause().getMessage()).doesNotContain(invalidId.toString());
                });
    }

    @Test void clearingValidationIgnoresAnEarlierGenerationMarkerWithoutRetirement() {
        var gen2 = scope(2);
        var gen3 = scope(3);
        var gen4 = scope(4);
        var gen5 = scope(5);
        var state = stateDoc(10L, 10L);

        // A never-deleted pipeline at generation 4 still holding the completed 2 -> 3 marker.
        var markerGen3 = rebuildMarker(gen2, gen3, GEN3_PREP, GEN2_PREP, 3L, 4L, claimFence(2L, 1L));
        assertThatCode(() -> MongoCachePipelineRebuilds.requirePriorMarkerForClearing(
                claimRow(7L, 2L, GEN4_PREP, markerGen3, null), gen4, GEN4_PREP, state)).doesNotThrowAnyException();
        assertThatCode(() -> MongoCachePipelineRebuilds.requirePriorMarkerForClearing(
                claimRow(7L, 2L, GEN4_PREP, markerGen3, null), gen5, GEN4_PREP, state)).doesNotThrowAnyException();
        var sameExecution = rebuildMarker(gen2, gen3, GEN3_PREP, GEN2_PREP, 3L, 4L, claimFence(2L, 2L));
        assertThatCode(() -> MongoCachePipelineRebuilds.requirePriorMarkerForClearing(
                claimRow(7L, 2L, GEN4_PREP, sameExecution, null), gen4, GEN4_PREP, state)).doesNotThrowAnyException();

        var nullRetirement = claimRow(7L, 2L, GEN4_PREP, markerGen3, null).append("pipelineRetirement", null);
        assertUnreadableDuringClearing(nullRetirement, gen4, GEN4_PREP, state);
        var malformedRetirement = claimRow(7L, 2L, GEN4_PREP, markerGen3, null).append("pipelineRetirement", "not-a-doc");
        assertUnreadableDuringClearing(malformedRetirement, gen4, GEN4_PREP, state);

        // Counters that reach the live checkpoint or claim do not prove an earlier generation.
        var epochAtLive = rebuildMarker(gen2, gen3, GEN3_PREP, GEN2_PREP, 10L, 4L, claimFence(2L, 1L));
        assertUnreadableDuringClearing(claimRow(7L, 2L, GEN4_PREP, epochAtLive, null), gen4, GEN4_PREP, state);
        var fenceAtLive = rebuildMarker(gen2, gen3, GEN3_PREP, GEN2_PREP, 3L, 10L, claimFence(2L, 1L));
        assertUnreadableDuringClearing(claimRow(7L, 2L, GEN4_PREP, fenceAtLive, null), gen4, GEN4_PREP, state);
        var claimAtLive = rebuildMarker(gen2, gen3, GEN3_PREP, GEN2_PREP, 3L, 4L, claimFence(7L, 1L));
        assertUnreadableDuringClearing(claimRow(7L, 2L, GEN4_PREP, claimAtLive, null), gen4, GEN4_PREP, state);
        var executionAboveLive = rebuildMarker(gen2, gen3, GEN3_PREP, GEN2_PREP, 3L, 4L, claimFence(2L, 3L));
        assertUnreadableDuringClearing(claimRow(7L, 2L, GEN4_PREP, executionAboveLive, null), gen4, GEN4_PREP, state);

        // A future generation, another business scope or another pipeline is never an earlier marker.
        var futureMarker = rebuildMarker(gen4, gen5, GEN4_PREP, GEN3_PREP, 3L, 4L, claimFence(2L, 1L));
        assertUnreadableDuringClearing(claimRow(7L, 2L, GEN4_PREP, futureMarker, null), gen4, GEN4_PREP, state);
        var otherCache = rebuildMarker(new PipelineIntentScope(CLUSTER, 1, "other-cache", PIPELINE, 2),
                new PipelineIntentScope(CLUSTER, 1, "other-cache", PIPELINE, 3), GEN3_PREP, GEN2_PREP, 3L, 4L, claimFence(2L, 1L));
        assertUnreadableDuringClearing(claimRow(7L, 2L, GEN4_PREP, otherCache, null), gen4, GEN4_PREP, state);
        var otherBinding = rebuildMarker(new PipelineIntentScope(CLUSTER, 2, CACHE, PIPELINE, 2),
                new PipelineIntentScope(CLUSTER, 2, CACHE, PIPELINE, 3), GEN3_PREP, GEN2_PREP, 3L, 4L, claimFence(2L, 1L));
        assertUnreadableDuringClearing(claimRow(7L, 2L, GEN4_PREP, otherBinding, null), gen4, GEN4_PREP, state);
        var otherPipeline = rebuildMarker(new PipelineIntentScope(CLUSTER, 1, CACHE, "other", 2),
                new PipelineIntentScope(CLUSTER, 1, CACHE, "other", 3), GEN3_PREP, GEN2_PREP, 3L, 4L, claimFence(2L, 1L));
        assertUnreadableDuringClearing(claimRow(7L, 2L, GEN4_PREP, otherPipeline, null), gen4, GEN4_PREP, state);
    }

    @Test void requirePriorMarkerRejectsStructurallyCorruptedMarkers() {
        var gen2 = scope(2);
        var state = stateDoc(5L, 5L);
        var valid = rebuildMarker(scope(1), gen2, GEN2_PREP, PREV_PREP, 2L, 3L, claimFence(2L, 1L));

        var nullMarker = new Document(claimRow(6L, 2L, GEN2_PREP, null, null)).append("pipelineRebuild", null);
        assertUnreadable(nullMarker, gen2, GEN2_PREP, state);

        var extraKey = new Document(valid).append("extra", 1);
        assertUnreadable(claimRow(6L, 2L, GEN2_PREP, extraKey, null), gen2, GEN2_PREP, state);

        var badVersion = new Document(valid).append("formatVersion", 2);
        assertUnreadable(claimRow(6L, 2L, GEN2_PREP, badVersion, null), gen2, GEN2_PREP, state);

        var blankOp = new Document(valid).append("operationId", " ");
        assertUnreadable(claimRow(6L, 2L, GEN2_PREP, blankOp, null), gen2, GEN2_PREP, state);
        var nonStringOp = new Document(valid).append("operationId", 42);
        assertUnreadable(claimRow(6L, 2L, GEN2_PREP, nonStringOp, null), gen2, GEN2_PREP, state);

        var badHash = new Document(valid).append("confirmationHash", "not-hex");
        assertUnreadable(claimRow(6L, 2L, GEN2_PREP, badHash, null), gen2, GEN2_PREP, state);
        var nonStringHash = new Document(valid).append("confirmationHash", 42);
        assertUnreadable(claimRow(6L, 2L, GEN2_PREP, nonStringHash, null), gen2, GEN2_PREP, state);

        var badEpoch = new Document(valid).append("checkpointEpoch", 99L);
        assertUnreadable(claimRow(6L, 2L, GEN2_PREP, badEpoch, null), gen2, GEN2_PREP, state);
        var zeroEpoch = new Document(valid).append("checkpointEpoch", 0L);
        assertUnreadable(claimRow(6L, 2L, GEN2_PREP, zeroEpoch, null), gen2, GEN2_PREP, state);
        var nonLongEpoch = new Document(valid).append("checkpointEpoch", "2");
        assertUnreadable(claimRow(6L, 2L, GEN2_PREP, nonLongEpoch, null), gen2, GEN2_PREP, state);

        var badFence = new Document(valid).append("runtimeWriteFence", 1L);
        assertUnreadable(claimRow(6L, 2L, GEN2_PREP, badFence, null), gen2, GEN2_PREP, state);
        var highFence = new Document(valid).append("runtimeWriteFence", 99L);
        assertUnreadable(claimRow(6L, 2L, GEN2_PREP, highFence, null), gen2, GEN2_PREP, state);
        var nonLongFence = new Document(valid).append("runtimeWriteFence", "3");
        assertUnreadable(claimRow(6L, 2L, GEN2_PREP, nonLongFence, null), gen2, GEN2_PREP, state);

        var badUuid = new Document(valid).append("preparationId", "not-a-uuid");
        assertUnreadable(claimRow(6L, 2L, GEN2_PREP, badUuid, null), gen2, GEN2_PREP, state);

        var nonConsecutive = new Document(valid).append("originalScope", MongoPipelinePreparationFacts.scope(scope(2)));
        assertUnreadable(claimRow(6L, 2L, GEN2_PREP, nonConsecutive, null), gen2, GEN2_PREP, state);
        var differentPipeline = new Document(valid).append("originalScope",
                MongoPipelinePreparationFacts.scope(new PipelineIntentScope(CLUSTER, 1, CACHE, "other", 1)));
        assertUnreadable(claimRow(6L, 2L, GEN2_PREP, differentPipeline, null), gen2, GEN2_PREP, state);
        var differentCache = new Document(valid).append("originalScope",
                MongoPipelinePreparationFacts.scope(new PipelineIntentScope(CLUSTER, 1, "other-cache", PIPELINE, 1)));
        assertUnreadable(claimRow(6L, 2L, GEN2_PREP, differentCache, null), gen2, GEN2_PREP, state);

        var lowClaim = new Document(valid).append("claim", WorkloadClaimDocuments.stored(claimFence(1L, 1L)));
        assertUnreadable(claimRow(6L, 2L, GEN2_PREP, lowClaim, null), gen2, GEN2_PREP, state);
    }

    @Test void detachGuardBlocksCurrentRebuildMarkerAndAllowsLegacyPreRetirementMarker() {
        var gen1 = scope(1);
        var gen2 = scope(2);
        var gen3 = scope(3);
        var state = stateDoc(10L, 10L);
        var markerGen2 = rebuildMarker(gen1, gen2, GEN2_PREP, PREV_PREP, 3L, 4L, claimFence(2L, 1L));

        var currentRow = claimRow(6L, 2L, GEN2_PREP, markerGen2, null);
        assertThatThrownBy(() -> MongoSrsConsumerStore.requireDetachWithoutActiveRebuild(currentRow, gen2, state, "chain-1"))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.SRS_FULL_PREPARATION_UNPROVEN);
                    assertThat(failure.args()).containsEntry("chain", "chain-1");
                });

        var retiredGen2 = retiredState(gen2, GEN2_PREP, 5L, 6L, claimFence(4L, 1L));
        var recreatedRow = claimRow(6L, 2L, GEN3_PREP, markerGen2, retiredGen2);
        assertThatCode(() -> MongoSrsConsumerStore.requireDetachWithoutActiveRebuild(recreatedRow, gen3, state, "chain-1"))
                .doesNotThrowAnyException();

        var corruptedRetired = retiredState(gen2, GEN2_PREP, 99L, 6L, claimFence(4L, 1L));
        var corruptedRow = claimRow(6L, 2L, GEN3_PREP, markerGen2, corruptedRetired);
        assertThatThrownBy(() -> MongoSrsConsumerStore.requireDetachWithoutActiveRebuild(corruptedRow, gen3, state, "chain-1"))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(failure.args()).containsEntry("id", PIPELINE).containsEntry("field", "pipeline-rebuild");
                });
    }

    @ParameterizedTest
    @ValueSource(strings = {"preparationId", "previousPreparationId"})
    void detachGuardPreservesTheExistingDiagnosticForInvalidPreparationIds(String field) {
        var gen2 = scope(2);
        var marker = rebuildMarker(scope(1), gen2, GEN2_PREP, PREV_PREP, 3L, 4L, claimFence(2L, 1L));
        marker.put(field, "invalid-uuid");
        var row = claimRow(6L, 2L, GEN2_PREP, marker, null);

        assertThatThrownBy(() -> MongoSrsConsumerStore.requireDetachWithoutActiveRebuild(
                row, gen2, stateDoc(10L, 10L), "chain-1"))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(failure.args()).containsExactlyInAnyOrderEntriesOf(
                            java.util.Map.of("id", PIPELINE, "field", "pipeline-rebuild"));
                    assertThat(failure).hasNoCause().hasMessageNotContaining("invalid-uuid");
                });
    }

    @Test void detachGuardRejectsAnEarlierGenerationMarkerWithoutRetirement() {
        var marker = rebuildMarker(scope(1), scope(2), GEN2_PREP, PREV_PREP, 3L, 4L, claimFence(2L, 1L));
        var neverDeleted = claimRow(6L, 2L, GEN3_PREP, marker, null);

        assertUnreadable(() -> MongoSrsConsumerStore.requireDetachWithoutActiveRebuild(
                neverDeleted, scope(3), stateDoc(10L, 10L), "chain-1"));
    }

    @Test void issuePipelineLeaseAppliesOptionalUnsetFieldsAtomically() {
        @SuppressWarnings("unchecked")
        MongoCollection<Document> collection = mock(MongoCollection.class);
        when(collection.withReadPreference(any())).thenReturn(collection);
        when(collection.withReadConcern(any())).thenReturn(collection);
        when(collection.withWriteConcern(any())).thenReturn(collection);
        ClientSession session = mock(ClientSession.class);
        UpdateResult matched = mock(UpdateResult.class);
        UpdateResult missed = mock(UpdateResult.class);
        when(matched.getMatchedCount()).thenReturn(1L);
        when(missed.getMatchedCount()).thenReturn(0L);
        when(collection.updateOne(eq(session), any(Bson.class), any(Bson.class))).thenReturn(matched, matched, missed);

        var store = new MongoWorkloadClaimStore(collection).inStrictSession(session);
        var expected = new Document("_id", "k");
        var fields = new Document("ownerNodeId", OWNER.nodeId());
        var now = Date.from(Instant.parse("2026-12-08T00:00:00Z"));
        var ttl = Duration.ofSeconds(30);

        assertThat(store.issuePipelineLease(expected, fields, now, ttl)).isTrue();
        assertThat(store.issuePipelineLease(expected, fields, Set.of("pipelineRebuild"), now, ttl)).isTrue();
        assertThat(store.issuePipelineLease(expected, fields, Set.of("pipelineRebuild"), now, ttl)).isFalse();

        ArgumentCaptor<Document> updates = ArgumentCaptor.forClass(Document.class);
        verify(collection, org.mockito.Mockito.times(3)).updateOne(eq(session), eq(expected), updates.capture());
        assertThat(updates.getAllValues().get(0)).containsKey("$set").doesNotContainKey("$unset");
        assertThat(updates.getAllValues().get(1)).containsKey("$set").containsKey("$unset");
        assertThat(updates.getAllValues().get(1).get("$unset", Document.class)).containsEntry("pipelineRebuild", "");
    }

    private static PipelineIntentScope scope(long generation) {
        return new PipelineIntentScope(CLUSTER, 1, CACHE, PIPELINE, generation);
    }

    private static WorkloadClaimFence claimFence(long claimGeneration, long executionGeneration) {
        return new WorkloadClaimFence(new WorkloadClaimKey(CLUSTER, WorkloadClaimType.PIPELINE_ACTUATION, PIPELINE),
                OWNER, claimGeneration, executionGeneration, 1);
    }

    private static Document stateDoc(long epoch, long writeFence) {
        return new Document("epoch", epoch).append("runtimeWriteFence", writeFence);
    }

    private static PipelineRetiredState retiredState(PipelineIntentScope scope, String prepId,
            long epoch, long writeFence, WorkloadClaimFence claim) {
        return new PipelineRetiredState(scope, "retire-op", claim, epoch, writeFence, prepId, HASH);
    }

    private static Document rebuildMarker(PipelineIntentScope original, PipelineIntentScope target,
            String prepId, String previousPrepId, long epoch, long writeFence, WorkloadClaimFence claim) {
        return new Document("formatVersion", 1)
                .append("operationId", "rebuild-op")
                .append("confirmationHash", HASH)
                .append("originalScope", MongoPipelinePreparationFacts.scope(original))
                .append("targetScope", MongoPipelinePreparationFacts.scope(target))
                .append("preparationId", prepId)
                .append("previousPreparationId", previousPrepId)
                .append("issuerNode", WorkloadClaimDocuments.stored(ISSUER))
                .append("claim", WorkloadClaimDocuments.stored(claim))
                .append("checkpointEpoch", epoch)
                .append("runtimeWriteFence", writeFence);
    }

    private static Document claimRow(long claimGen, long execGen, String prepId, Document marker,
            PipelineRetiredState retired) {
        var row = new Document("claimGeneration", claimGen)
                .append("executionGeneration", execGen)
                .append("pipelinePreparation", MongoCachePipelinePreparations.marker(prepId,
                        io.tapstate.spi.store.PipelineCachePreparations.Phase.PREPARED));
        if (marker != null) row.append("pipelineRebuild", marker);
        if (retired != null) row.append("pipelineRetirement", MongoPipelineRetirementFacts.cache(retired));
        return row;
    }

    private static void assertUnreadable(Document row, PipelineIntentScope scope, String prepId, Document state) {
        assertUnreadable(() -> MongoCachePipelineRebuilds.requirePriorMarker(row, scope, prepId, state));
    }

    private static void assertUnreadableDuringClearing(Document row, PipelineIntentScope scope, String prepId, Document state) {
        assertUnreadable(() -> MongoCachePipelineRebuilds.requirePriorMarkerForClearing(row, scope, prepId, state));
    }

    private static void assertUnreadable(Runnable action) {
        assertThatThrownBy(action::run)
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(failure.args()).containsEntry("id", PIPELINE).containsEntry("field", "pipeline-rebuild");
                });
    }
}
