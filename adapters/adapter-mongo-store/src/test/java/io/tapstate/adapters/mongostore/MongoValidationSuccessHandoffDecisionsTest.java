package io.tapstate.adapters.mongostore;

import com.mongodb.client.ClientSession;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.result.DeleteResult;
import com.mongodb.client.result.UpdateResult;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.ValidationError;
import io.tapstate.core.validation.ValidationMode;
import io.tapstate.core.validation.ValidationRunIdentity;
import io.tapstate.core.validation.ValidationRunState;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.ValidationReportAdmission.Start;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Local handoff identity, accounting and replay decisions use a controlled collection boundary. */
class MongoValidationSuccessHandoffDecisionsTest {
    private static final Instant COMPLETED_AT = Instant.parse("2026-12-04T12:34:56.123456789Z");
    private static final CacheBusinessScope SCOPE = new CacheBusinessScope("cluster", 1, "cache-original");
    private static final Start ORIGINAL = MongoValidationSuccessHandoffStoreTest.start("cluster", "original");

    @Test
    void frozenProgressSeparatesDeliveryBatchesFromIndividualRecoveryTargets() {
        var f = new Fixture();
        assertThat(f.store.progress(null)).isNull();
        assertThat(f.store.progress(new Document("phase", "COMPLETED"))).isNull();
        var progress = f.store.progress(progress(2, 1, 101, 100));
        assertThat(progress.recoveryBatches()).isEqualTo(2);
        assertThat(progress.complete()).isFalse();
        assertThat(f.store.progress(progress(2, 2, 101, 101)).complete()).isTrue();
        assertThat(f.store.progress(progress(0, 0, 0, 0)).complete()).isTrue();
    }

    @ParameterizedTest
    @ValueSource(strings = {"negative-deliveries", "negative-recoveries", "too-many-batches",
            "negative-next-delivery", "past-next-delivery", "negative-next-recovery", "past-next-recovery"})
    void malformedFrozenProgressCannotAdvanceOrRelease(String damage) {
        var f = new Fixture();
        var value = progress(2, 1, 101, 1);
        switch (damage) {
            case "negative-deliveries" -> value.put("deliveryBatches", -1);
            case "negative-recoveries" -> value.put("recoveryTargets", -1);
            case "too-many-batches" -> value.put("deliveryBatches", 255);
            case "negative-next-delivery" -> value.put("nextDelivery", -1);
            case "past-next-delivery" -> value.put("nextDelivery", 3);
            case "negative-next-recovery" -> value.put("nextRecovery", -1);
            case "past-next-recovery" -> value.put("nextRecovery", 102);
            default -> throw new AssertionError(damage);
        }
        assertThatThrownBy(() -> f.store.progress(value)).isInstanceOf(TapstateException.class);
        verify(f.rows, never()).updateOne(any(ClientSession.class), any(Bson.class), any(Bson.class));
    }

    @Test
    void unpreparedCapabilityPreservesOptionalCallersAndRefusesRequiredAdmission() {
        var f = new Fixture();
        f.schema = new Document("installedVersion", 1);
        assertThat(f.store.reserveIfPrepared(f.session, ORIGINAL, SCOPE)).isFalse();
        assertThat(f.store.requireReservationIfPrepared(f.session, ORIGINAL, SCOPE, f.schema)).isFalse();
        assertThatThrownBy(() -> f.store.reserveIfPrepared(f.session, ORIGINAL, SCOPE, true))
                .isInstanceOf(TapstateException.class);
        verify(f.rows, never()).insertOne(any(ClientSession.class), any(Document.class));
    }

    @Test
    void reservationReadsRequireTheOriginalTransactionAndSameClusterCapability() {
        var f = new Fixture();
        when(f.session.hasActiveTransaction()).thenReturn(false);
        assertThatThrownBy(() -> f.store.enabled(f.session)).isInstanceOf(IllegalStateException.class);
        when(f.session.hasActiveTransaction()).thenReturn(true);
        var foreign = MongoValidationSchema.configurationMarker("original-operation", "READY", 0, new CacheBusinessScope("foreign", 1, "cache"));
        foreign.put("successHandoff", marker("READY"));
        f.schema = new Document("installedVersion", 3).append("validation", foreign);
        assertThatThrownBy(() -> f.store.enabled(f.session)).isInstanceOf(TapstateException.class);
    }

    @Test
    void aNewReservationChargesExactlyOneSlotAndReplayDoesNotChargeAgain() {
        var f = new Fixture();
        assertThat(f.store.reserveIfPrepared(f.session, ORIGINAL, SCOPE, true)).isTrue();
        verify(f.rows).updateOne(f.session, new Document("reservations", new Document("$lt", 4096))
                        .append("_id", "quota").append("clusterId", "cluster"),
                new Document("$inc", new Document("reservations", 1)));
        verify(f.rows).insertOne(f.session, MongoValidationSuccessHandoffStore.reservation(ORIGINAL, SCOPE));
        f.reservation = MongoValidationSuccessHandoffStore.reservation(ORIGINAL, SCOPE);
        assertThat(f.store.reserveIfPrepared(f.session, ORIGINAL, SCOPE, true)).isFalse();
        assertThat(f.store.awaitingTerminal(f.session, ORIGINAL)).isTrue();
    }

    @Test
    void reservationCapacityAndForeignScopeRefuseBeforePublishingARow() {
        var f = new Fixture();
        when(f.rows.updateOne(eq(f.session), any(Bson.class), any(Bson.class)))
                .thenReturn(UpdateResult.acknowledged(0, 0L, null));
        assertThatThrownBy(() -> f.store.reserveIfPrepared(f.session, ORIGINAL, SCOPE, true))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(ValidationError.VALUE_LIMIT_EXCEEDED);
                    assertThat(failure.args()).containsEntry("limit", "validation.successHandoffReservations");
                });
        verify(f.rows, never()).insertOne(any(ClientSession.class), any(Document.class));
        assertThatThrownBy(() -> f.store.reserveIfPrepared(f.session, ORIGINAL,
                new CacheBusinessScope("foreign", 1, "cache"), true)).isInstanceOf(TapstateException.class);
    }

    @Test
    void reservationRequiresTheExactOriginalCacheScopeAndFullRun() {
        var f = new Fixture();
        f.reservation = MongoValidationSuccessHandoffStore.reservation(ORIGINAL, SCOPE);
        assertThat(f.store.requireReservationIfPrepared(f.session, ORIGINAL, SCOPE, f.schema)).isTrue();
        var changedScope = new CacheBusinessScope("cluster", 2, "cache-replacement");
        assertThatThrownBy(() -> f.store.requireReservationIfPrepared(f.session, ORIGINAL, changedScope, f.schema))
                .isInstanceOf(TapstateException.class);
        var run = ORIGINAL.run();
        var incremental = new Start(ORIGINAL.task(), ORIGINAL.configurationRevision(), ORIGINAL.sequence(),
                ORIGINAL.commandId(), new ValidationRunIdentity(run.owner(), run.taskId(), run.runId(),
                        ValidationMode.INCREMENTAL, run.specHash(), run.keyMappingRevision(), run.comparisonRulesVersion()));
        assertThatThrownBy(() -> f.store.reserveIfPrepared(f.session, incremental, SCOPE, true))
                .isInstanceOf(TapstateException.class);
        f.reservation = null;
        assertThatThrownBy(() -> f.store.requireReservationIfPrepared(f.session, ORIGINAL, SCOPE, f.schema))
                .isInstanceOf(TapstateException.class);
    }

    @Test
    void completedOriginalRetainsItsNanosecondTimeAndOnlyMatchesTheSameReceipt() {
        var f = new Fixture();
        f.reservation = completed();
        assertThat(f.store.confirmsCompletion(f.session, ORIGINAL, COMPLETED_AT)).isTrue();
        assertThat(f.store.confirmsCompletion(f.session, ORIGINAL, COMPLETED_AT.plusNanos(1))).isFalse();
        assertThat(f.store.completedRow(f.session, ORIGINAL, COMPLETED_AT)).isEqualTo(f.reservation);
        assertThatThrownBy(() -> f.store.completedRow(f.session, ORIGINAL, COMPLETED_AT.plusNanos(1)))
                .isInstanceOf(TapstateException.class);
        assertThat(f.store.awaitingTerminal(f.session, ORIGINAL)).isFalse();
        f.reservation = null;
        assertThat(f.store.completedRow(f.session, ORIGINAL, COMPLETED_AT)).isNull();
        assertThat(f.store.confirmsCompletion(f.session, ORIGINAL, COMPLETED_AT)).isFalse();
        assertThat(f.store.awaitingTerminal(f.session, ORIGINAL)).isFalse();
    }

    @ParameterizedTest
    @ValueSource(strings = {"wrong-key", "wrong-cluster", "wrong-mode", "missing-scope",
            "scope-wrong-type", "zero-scope", "maximum-scope", "blank-incarnation", "missing-time",
            "seconds-wrong-type", "nanos-wrong-type", "negative-nanos", "billion-nanos", "too-early", "too-late",
            "reserved-with-time", "unknown-phase", "oversize"})
    void corruptRetainedCompletionsCannotConfirmSuccess(String damage) {
        var f = new Fixture();
        f.reservation = completed();
        switch (damage) {
            case "wrong-key" -> f.reservation.put("_id", "different");
            case "wrong-cluster" -> {
                var foreign = MongoValidationSuccessHandoffStoreTest.start("foreign", "original");
                f.reservation = MongoValidationSuccessHandoffStore.reservation(foreign, new CacheBusinessScope("foreign", 1, "cache"));
            }
            case "wrong-mode" -> {
                f.reservation.get("original", Document.class).put("mode", "INCREMENTAL");
            }
            case "missing-scope" -> f.reservation.remove("bindingVersion");
            case "scope-wrong-type" -> f.reservation.put("bindingVersion", 1);
            case "zero-scope" -> f.reservation.put("bindingVersion", 0L);
            case "maximum-scope" -> f.reservation.put("bindingVersion", Long.MAX_VALUE);
            case "blank-incarnation" -> f.reservation.put("cacheIncarnation", "");
            case "missing-time" -> f.reservation.remove("completedAt");
            case "seconds-wrong-type" -> f.reservation.get("completedAt", Document.class).put("seconds", 1);
            case "nanos-wrong-type" -> f.reservation.get("completedAt", Document.class).put("nanos", 1L);
            case "negative-nanos" -> f.reservation.get("completedAt", Document.class).put("nanos", -1);
            case "billion-nanos" -> f.reservation.get("completedAt", Document.class).put("nanos", 1_000_000_000);
            case "too-early" -> f.reservation.get("completedAt", Document.class).put("seconds", Instant.MIN.getEpochSecond() - 1);
            case "too-late" -> f.reservation.get("completedAt", Document.class).put("seconds", Instant.MAX.getEpochSecond() + 1);
            case "reserved-with-time" -> f.reservation.put("phase", "RESERVED");
            case "unknown-phase" -> f.reservation.put("phase", "UNKNOWN");
            case "oversize" -> f.reservation.put("padding", "x".repeat(17 * 1024));
            default -> throw new AssertionError(damage);
        }
        assertThatThrownBy(() -> f.store.awaitingTerminal(f.session, ORIGINAL)).isInstanceOf(TapstateException.class);
    }

    @Test
    void settlementNeedsAReservedOriginalAndOneConfirmedCompletionTime() {
        var f = new Fixture();
        var success = evidence(ValidationRunState.COMPLETED, COMPLETED_AT, false, true);
        assertThatThrownBy(() -> f.store.settle(f.session, ORIGINAL, SCOPE, success)).isInstanceOf(TapstateException.class);
        assertThat(f.store.settle(f.session, ORIGINAL, SCOPE, evidence(ValidationRunState.FAILED, COMPLETED_AT, false, false))).isFalse();
        f.reservation = MongoValidationSuccessHandoffStore.reservation(ORIGINAL, SCOPE);
        assertThat(f.store.settle(f.session, ORIGINAL, SCOPE, success)).isTrue();
        verify(f.rows).updateOne(f.session, f.reservation, new Document("$set", new Document("phase", "COMPLETED")
                .append("completedAt", time(COMPLETED_AT))));
        assertThatThrownBy(() -> f.store.settle(f.session, ORIGINAL, SCOPE,
                evidence(ValidationRunState.COMPLETED, null, false, true))).isInstanceOf(TapstateException.class);
        f.reservation = completed();
        assertThat(f.store.settle(f.session, ORIGINAL, SCOPE, success)).isFalse();
        assertThatThrownBy(() -> f.store.settle(f.session, ORIGINAL, SCOPE,
                evidence(ValidationRunState.COMPLETED, COMPLETED_AT.plusNanos(1), false, true)))
                .isInstanceOf(TapstateException.class);
        assertThat(f.store.settle(f.session, ORIGINAL, SCOPE, evidence(null, null, false, false))).isFalse();
        assertThatThrownBy(() -> f.store.settle(f.session, ORIGINAL, SCOPE,
                evidence(ValidationRunState.FAILED, COMPLETED_AT, false, false))).isInstanceOf(TapstateException.class);
    }

    @Test
    void uncertainAbsenceKeepsItsSlotWhileFailureOrConfirmedFencingReleasesIt() {
        var f = new Fixture();
        f.reservation = MongoValidationSuccessHandoffStore.reservation(ORIGINAL, SCOPE);
        assertThat(f.store.settle(f.session, ORIGINAL, SCOPE, evidence(null, null, false, false))).isFalse();
        verify(f.rows, never()).deleteOne(any(ClientSession.class), any(Bson.class));
        assertThat(f.store.settle(f.session, ORIGINAL, SCOPE, evidence(null, null, true, false))).isTrue();
        assertThat(f.store.settle(f.session, ORIGINAL, SCOPE, evidence(ValidationRunState.STOPPED, COMPLETED_AT, false, true))).isTrue();
        verify(f.rows, org.mockito.Mockito.times(2)).updateOne(f.session,
                new Document("_id", "quota").append("clusterId", "cluster").append("reservations", new Document("$gt", 0)),
                new Document("$inc", new Document("reservations", -1)));
    }

    @Test
    void failedConditionalWritesCannotAcknowledgeSettlementOrRelease() {
        var f = new Fixture();
        f.reservation = MongoValidationSuccessHandoffStore.reservation(ORIGINAL, SCOPE);
        when(f.rows.updateOne(eq(f.session), any(Bson.class), any(Bson.class)))
                .thenReturn(UpdateResult.acknowledged(0, 0L, null));
        assertThatThrownBy(() -> f.store.settle(f.session, ORIGINAL, SCOPE,
                evidence(ValidationRunState.COMPLETED, COMPLETED_AT, false, true))).isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> f.store.settle(f.session, ORIGINAL, SCOPE,
                evidence(ValidationRunState.FAILED, COMPLETED_AT, false, true))).isInstanceOf(TapstateException.class);
        when(f.rows.deleteOne(eq(f.session), any(Bson.class))).thenReturn(DeleteResult.acknowledged(0));
        assertThatThrownBy(() -> f.store.settle(f.session, ORIGINAL, SCOPE,
                evidence(ValidationRunState.FAILED, COMPLETED_AT, false, true))).isInstanceOf(TapstateException.class);
    }

    @Test
    void recoveryIndexCrossesBatchBoundariesWithoutAdvancingAnAlreadyCompleteTarget() {
        var f = new Fixture();
        f.batches.put(2, MongoValidationSuccessHandoffStore.batch(ORIGINAL, 2,
                List.of(new Document("target", "last"))));
        assertThat(f.store.recoveryTarget(f.session, ORIGINAL,
                new MongoValidationSuccessHandoffStore.Progress(1, 1, 101, 100)))
                .isEqualTo(new Document("target", "last"));
        assertThat(f.store.recoveryTarget(f.session, ORIGINAL,
                new MongoValidationSuccessHandoffStore.Progress(1, 1, 101, 101))).isNull();
        f.batches.put(0, MongoValidationSuccessHandoffStore.batch(ORIGINAL, 0,
                List.of(new Document("target", "first"))));
        assertThat(f.store.deliveryBatch(f.session, ORIGINAL,
                new MongoValidationSuccessHandoffStore.Progress(1, 0, 0, 0)))
                .containsExactly(new Document("target", "first"));
        f.batches.clear();
        assertThatThrownBy(() -> f.store.deliveryBatch(f.session, ORIGINAL,
                new MongoValidationSuccessHandoffStore.Progress(1, 0, 0, 0))).isInstanceOf(TapstateException.class);
    }

    @Test
    void completedReleaseReturnsTheExactOriginalSlotAndBatchBytes() {
        var f = new Fixture();
        var row = completed();
        var first = MongoValidationSuccessHandoffStore.batch(ORIGINAL, 0, List.of(new Document("target", "first")));
        var second = MongoValidationSuccessHandoffStore.batch(ORIGINAL, 1, List.of(new Document("target", "second")));
        f.batches.put(0, first);
        f.batches.put(1, second);
        long bytes = MongoValidationTaskCodec.bsonBytes(first) + MongoValidationTaskCodec.bsonBytes(second);
        var done = new MongoValidationSuccessHandoffStore.Progress(1, 1, 1, 1);
        f.store.release(f.session, row, ORIGINAL, done);
        verify(f.rows).updateOne(f.session, new Document("_id", "quota").append("clusterId", "cluster")
                        .append("reservations", new Document("$gt", 0)).append("batches", new Document("$gte", 2))
                        .append("batchBytes", new Document("$gte", bytes)),
                new Document("$inc", new Document("reservations", -1).append("batches", -2).append("batchBytes", -bytes)));
        assertThatThrownBy(() -> f.store.release(f.session, row, ORIGINAL,
                new MongoValidationSuccessHandoffStore.Progress(1, 0, 1, 1))).isInstanceOf(TapstateException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"missing", "extra-field", "foreign-cluster", "negative-reservations", "excess-reservations",
            "wrong-reservation-type", "negative-batches", "excess-batches", "negative-bytes", "excess-bytes", "wrong-byte-type"})
    void quotaCorruptionCannotAdmitMoreOriginals(String damage) {
        var f = new Fixture();
        switch (damage) {
            case "missing" -> f.quota = null;
            case "extra-field" -> f.quota.put("foreign", 1);
            case "foreign-cluster" -> f.quota.put("clusterId", "foreign");
            case "negative-reservations" -> f.quota.put("reservations", -1);
            case "excess-reservations" -> f.quota.put("reservations", 4097);
            case "wrong-reservation-type" -> f.quota.put("reservations", 1L);
            case "negative-batches" -> f.quota.put("batches", -1);
            case "excess-batches" -> f.quota.put("batches", 257);
            case "negative-bytes" -> f.quota.put("batchBytes", -1L);
            case "excess-bytes" -> f.quota.put("batchBytes", MongoValidationSuccessHandoffStore.BATCH_BUDGET + 1);
            case "wrong-byte-type" -> f.quota.put("batchBytes", 0);
            default -> throw new AssertionError(damage);
        }
        assertThatThrownBy(() -> f.store.requireQuota(f.session)).isInstanceOf(TapstateException.class);
    }

    @Test
    void aBatchReplayMatchesTheFrozenContentAndChargesOnlyANewBatch() {
        var f = new Fixture();
        f.reservation = completed();
        var target = new Document("target", "receiver");
        assertThat(f.store.putBatch(f.session, ORIGINAL, 0, List.of(target))).isTrue();
        var expected = MongoValidationSuccessHandoffStore.batch(ORIGINAL, 0, List.of(target));
        f.batches.put(0, expected);
        assertThat(f.store.putBatch(f.session, ORIGINAL, 0, List.of(target))).isFalse();
        assertThatThrownBy(() -> f.store.putBatch(f.session, ORIGINAL, 0,
                List.of(new Document("target", "replacement")))).isInstanceOf(TapstateException.class);
        f.reservation = MongoValidationSuccessHandoffStore.reservation(ORIGINAL, SCOPE);
        assertThatThrownBy(() -> f.store.putBatch(f.session, ORIGINAL, 1, List.of(target))).isInstanceOf(TapstateException.class);
    }

    @Test
    void invalidBatchOrdinalAndEmptyTargetsNeverConsumeCapacity() {
        var empty = List.<Document>of();
        var target = List.of(new Document("target", "receiver"));
        assertThatThrownBy(() -> MongoValidationSuccessHandoffStore.batch(ORIGINAL, -1, target)).isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> MongoValidationSuccessHandoffStore.batch(ORIGINAL, 256, target)).isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> MongoValidationSuccessHandoffStore.batch(ORIGINAL, 0, empty)).isInstanceOf(TapstateException.class);
        assertThat(MongoValidationSuccessHandoffStore.batch(ORIGINAL, 255, target).get("_id", Document.class))
                .containsEntry("ordinal", 255);
    }

    @Test
    void completedAndPendingPagesRetainTheOriginalKeysetAndRejectInvalidLimits() {
        var f = new Fixture();
        f.reservation = completed();
        var entry = f.store.completed(f.session, "previous-key", 100);
        assertThat(entry).singleElement().satisfies(value -> {
            assertThat(value.original()).isEqualTo(ORIGINAL);
            assertThat(value.scope()).isEqualTo(SCOPE);
            assertThat(value.completedAt()).isEqualTo(COMPLETED_AT);
            assertThat(value.key()).isEqualTo(MongoValidationSuccessHandoffStore.key(ORIGINAL));
        });
        f.reservation = MongoValidationSuccessHandoffStore.reservation(ORIGINAL, SCOPE);
        assertThat(f.store.pending(f.session, null, 1)).singleElement()
                .satisfies(value -> assertThat(value.completedAt()).isNull());
        assertThatThrownBy(() -> f.store.pending(f.session, null, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> f.store.completed(f.session, null, 101)).isInstanceOf(IllegalArgumentException.class);
        f.schema = new Document("installedVersion", 1);
        assertThat(f.store.pending(f.session, null, 100)).isEmpty();
        assertThat(f.store.completed(f.session, null, 100)).isEmpty();
    }

    @Test
    void batchStorageRequiresTheOriginalCompletedReservationAndItsRemainingBudget() {
        var f = new Fixture();
        var target = List.of(new Document("target", "receiver"));
        assertThatThrownBy(() -> f.store.putBatch(f.session, ORIGINAL, 0, target)).isInstanceOf(TapstateException.class);
        f.reservation = completed();
        when(f.rows.updateOne(eq(f.session), any(Bson.class), any(Bson.class)))
                .thenReturn(UpdateResult.acknowledged(0, 0L, null));
        assertThatThrownBy(() -> f.store.putBatch(f.session, ORIGINAL, 0, target))
                .isInstanceOfSatisfying(TapstateException.class, failure ->
                        assertThat(failure.args()).containsEntry("limit", "validation.successHandoffBatches"));
        verify(f.rows, never()).insertOne(any(ClientSession.class), any(Document.class));
    }

    @Test
    void freezingPublishesTheOriginalBatchCountsOnlyAfterTheirContentsAreBounded() {
        var f = new Fixture();
        f.reservation = completed();
        var deliveries = java.util.Collections.nCopies(101, new Document("delivery", "target"));
        var recoveries = List.of(new Document("recovery", "fault"));
        f.store.freeze(f.session, f.reservation, ORIGINAL, deliveries, recoveries);
        verify(f.rows).insertOne(f.session, MongoValidationSuccessHandoffStore.batch(ORIGINAL, 0, deliveries.subList(0, 100)));
        verify(f.rows).insertOne(f.session, MongoValidationSuccessHandoffStore.batch(ORIGINAL, 1, deliveries.subList(100, 101)));
        verify(f.rows).insertOne(f.session, MongoValidationSuccessHandoffStore.batch(ORIGINAL, 2, recoveries));
        verify(f.rows).updateOne(f.session, f.reservation, new Document("$set", progress(2, 0, 1, 0)));
        f.store.advance(f.session, f.reservation, false);
        f.store.advance(f.session, f.reservation, true);
        verify(f.rows).updateOne(f.session, f.reservation, new Document("$inc", new Document("nextDelivery", 1)));
        verify(f.rows).updateOne(f.session, f.reservation, new Document("$inc", new Document("nextRecovery", 1)));
    }

    @Test
    void failedProgressWritesAndOversizeReservationRefuseTheFrozenCommit() {
        var f = new Fixture();
        f.reservation = completed();
        when(f.rows.updateOne(eq(f.session), any(Bson.class), any(Bson.class)))
                .thenReturn(UpdateResult.acknowledged(0, 0L, null));
        assertThatThrownBy(() -> f.store.freeze(f.session, f.reservation, ORIGINAL, List.of(), List.of()))
                .isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> f.store.advance(f.session, f.reservation, false)).isInstanceOf(TapstateException.class);
        var oversized = new Document(f.reservation).append("padding", "x".repeat(17 * 1024));
        assertThatThrownBy(() -> f.store.freeze(f.session, oversized, ORIGINAL, List.of(), List.of()))
                .isInstanceOfSatisfying(TapstateException.class, failure ->
                        assertThat(failure.args()).containsEntry("limit", "validation.successHandoffReservationBytes"));
    }

    @Test
    void missingEmptyOrOversizeBatchesCannotReleaseAnOriginalCompletion() {
        var f = new Fixture();
        var done = new MongoValidationSuccessHandoffStore.Progress(1, 1, 0, 0);
        assertThatThrownBy(() -> f.store.release(f.session, completed(), ORIGINAL, done)).isInstanceOf(TapstateException.class);
        f.batches.put(0, new Document("targets", List.of()));
        assertThatThrownBy(() -> f.store.release(f.session, completed(), ORIGINAL, done)).isInstanceOf(TapstateException.class);
        f.batches.put(0, new Document("targets", List.of(new Document("target", "receiver")))
                .append("padding", "x".repeat(MongoValidationSuccessHandoffStore.MAX_BATCH_BYTES)));
        assertThatThrownBy(() -> f.store.release(f.session, completed(), ORIGINAL, done)).isInstanceOf(TapstateException.class);
    }

    @Test
    void failedDeletesOrQuotaDecrementsCannotAcknowledgeRelease() {
        var f = new Fixture();
        var done = new MongoValidationSuccessHandoffStore.Progress(1, 1, 0, 0);
        f.batches.put(0, MongoValidationSuccessHandoffStore.batch(ORIGINAL, 0, List.of(new Document("target", "receiver"))));
        when(f.rows.deleteOne(eq(f.session), any(Bson.class))).thenReturn(DeleteResult.acknowledged(0));
        assertThatThrownBy(() -> f.store.release(f.session, completed(), ORIGINAL, done)).isInstanceOf(TapstateException.class);
        when(f.rows.deleteOne(eq(f.session), any(Bson.class)))
                .thenReturn(DeleteResult.acknowledged(1), DeleteResult.acknowledged(0));
        assertThatThrownBy(() -> f.store.release(f.session, completed(), ORIGINAL, done)).isInstanceOf(TapstateException.class);
        when(f.rows.deleteOne(eq(f.session), any(Bson.class))).thenReturn(DeleteResult.acknowledged(1));
        when(f.rows.updateOne(eq(f.session), any(Bson.class), any(Bson.class)))
                .thenReturn(UpdateResult.acknowledged(0, 0L, null));
        assertThatThrownBy(() -> f.store.release(f.session, completed(), ORIGINAL, done)).isInstanceOf(TapstateException.class);
    }

    private static MongoValidationControlStore.HandoffEvidence evidence(ValidationRunState terminal, Instant at,
            boolean fenced, boolean required) {
        return new MongoValidationControlStore.HandoffEvidence(terminal, at, fenced, required);
    }

    private static Document progress(int deliveries, int nextDelivery, int recoveries, int nextRecovery) {
        return new Document("deliveryBatches", deliveries).append("nextDelivery", nextDelivery)
                .append("recoveryTargets", recoveries).append("nextRecovery", nextRecovery);
    }

    private static Document time(Instant at) {
        return new Document("seconds", at.getEpochSecond()).append("nanos", at.getNano());
    }

    private static Document completed() {
        return MongoValidationSuccessHandoffStore.reservation(ORIGINAL, SCOPE)
                .append("phase", "COMPLETED").append("completedAt", time(COMPLETED_AT));
    }

    private static Document marker(String phase) {
        return new Document("formatVersion", 1).append("operationId", UUID.fromString("5a5982ea-4fb4-471c-b48d-7734e48a43bc").toString())
                .append("phase", phase);
    }

    @SuppressWarnings("unchecked")
    private static final class Fixture {
        final MongoDatabase database = mock(MongoDatabase.class);
        final MongoCollection<Document> rows = mock(MongoCollection.class);
        final MongoCollection<Document> schemas = mock(MongoCollection.class);
        final ClientSession session = mock(ClientSession.class);
        final Map<Integer, Document> batches = new java.util.HashMap<>();
        Document schema = schema();
        Document reservation;
        Document quota = new Document("_id", "quota").append("clusterId", "cluster")
                .append("reservations", 0).append("batches", 0).append("batchBytes", 0L);
        final MongoValidationSuccessHandoffStore store;

        Fixture() {
            when(database.getCollection(SystemCollections.VALIDATION_SUCCESS_HANDOFFS.collectionName())).thenReturn(rows);
            when(database.getCollection(SystemCollections.SCHEMA_MIGRATIONS.collectionName())).thenReturn(schemas);
            when(session.hasActiveTransaction()).thenReturn(true);
            when(schemas.find(eq(session), any(Bson.class))).thenAnswer(call -> first(schema));
            when(rows.find(eq(session), any(Bson.class))).thenAnswer(call -> {
                var filter = (Document) call.getArgument(1);
                Object id = filter.get("_id");
                if ("quota".equals(id)) return first(quota);
                if (id instanceof Document batch && batch.containsKey("ordinal")) return first(batches.get(batch.getInteger("ordinal")));
                if (filter.containsKey("phase") && reservation != null && !filter.get("phase").equals(reservation.get("phase")))
                    return first(null);
                return first(reservation);
            });
            when(rows.updateOne(eq(session), any(Bson.class), any(Bson.class))).thenReturn(UpdateResult.acknowledged(1, 1L, null));
            when(rows.deleteOne(eq(session), any(Bson.class))).thenReturn(DeleteResult.acknowledged(1));
            store = new MongoValidationSuccessHandoffStore(database, "cluster");
        }

        private static Document schema() {
            var validation = MongoValidationSchema.configurationMarker("original-operation", "READY", 0, SCOPE);
            validation.put("successHandoff", marker("READY"));
            return new Document("installedVersion", 3).append("validation", validation);
        }

        private static FindIterable<Document> first(Document row) {
            FindIterable<Document> query = mock(FindIterable.class, RETURNS_SELF);
            when(query.first()).thenReturn(row);
            var cursor = (com.mongodb.client.MongoCursor<Document>) mock(com.mongodb.client.MongoCursor.class);
            when(cursor.hasNext()).thenReturn(row != null, false);
            when(cursor.next()).thenReturn(row);
            when(query.iterator()).thenReturn(cursor);
            return query;
        }
    }
}
