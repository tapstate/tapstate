package io.tapstate.adapters.mongostore;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.spi.store.*;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import java.time.Instant;
import java.util.UUID;
import static org.assertj.core.api.Assertions.*;

class MongoSrsKeyMoveRecoveryTest {
    private static final CacheBusinessScope CACHE = new CacheBusinessScope("cluster", 1, "cache");
    private static final PipelineIntentScope PIPELINE = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 1);
    private static final WorkloadClaimFence PRODUCER = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.CAPTURE, "capture"),
            new WorkloadOwner("node", "boot"), 1, 1, 1);
    private static final WorkloadClaimFence WRITER = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, "pipeline"),
            new WorkloadOwner("node", "boot"), 1, 1, 1);
    private static final Instant START = Instant.parse("2026-12-08T00:00:00Z");

    @Test void fixedReceiptSurvivesBsonRoundTripWithoutChangingTheOriginalRoot() {
        var root = root(); var before = new Document(root);
        var receipt = prepared(false);
        var retained = MongoSrsKeyMoveRecovery.with(root, receipt);
        assertThat(MongoSrsKeyMoveRecovery.read(Document.parse(retained.toJson(org.bson.json.JsonWriterSettings.builder().outputMode(org.bson.json.JsonMode.EXTENDED).build())))).contains(receipt);
        assertThat(MongoSrsRecoveryControls.read(retained)).isEmpty();
        MongoSrsRecoveryControls.requireOrdinary(retained);
        assertThat(MongoSrsRecoveryControls.originalControlRoot(retained)).isEqualTo(before);
        assertThat(root).isEqualTo(before);
        assertThat(MongoSrsKeyMoveRecovery.trimLimit(retained, 99)).isEqualTo(0);
    }

    @Test void aQuarantinedPrefixNeverBecomesOrdinaryWhenItsCandidateIsRevoked() {
        var prepared = prepared(true);
        var root = MongoSrsKeyMoveRecovery.with(root(), prepared);
        assertThat(MongoSrsKeyMoveRecovery.quarantine(root)).isTrue();
        assertThatThrownBy(() -> MongoSrsRecoveryControls.requireOrdinary(root)).isInstanceOf(TapstateException.class);
        var revoked = MongoSrsKeyMoveRecovery.transition(prepared, SrsKeyMoveRecovery.Phase.REVOKED, null, null, START.plusSeconds(1));
        var after = MongoSrsKeyMoveRecovery.with(root, revoked);
        assertThat(MongoSrsKeyMoveRecovery.quarantine(after)).isTrue();
        assertThatThrownBy(() -> MongoSrsRecoveryControls.requireOrdinary(after)).isInstanceOf(TapstateException.class);
    }

    @Test void consumeAndRevokeAreExclusiveAndConsumedCandidatesCannotBeRebound() {
        var sealed = MongoSrsKeyMoveRecovery.transition(prepared(false), SrsKeyMoveRecovery.Phase.SEALED, seal(), null, START.plusSeconds(1));
        var candidate = new SrsKeyMoveRecovery.Candidate(UUID.randomUUID(), WRITER, "run");
        var attached = MongoSrsKeyMoveRecovery.transition(sealed, SrsKeyMoveRecovery.Phase.ATTACHED, sealed.seal(), candidate, START.plusSeconds(2));
        var consumed = MongoSrsKeyMoveRecovery.transition(attached, SrsKeyMoveRecovery.Phase.CONSUMED, sealed.seal(), candidate, START.plusSeconds(3));
        assertThatThrownBy(() -> MongoSrsKeyMoveRecovery.transition(consumed, SrsKeyMoveRecovery.Phase.REVOKED, sealed.seal(), candidate, START.plusSeconds(4)))
                .isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> MongoSrsKeyMoveRecovery.transition(consumed, SrsKeyMoveRecovery.Phase.ATTACHED, sealed.seal(), candidate, START.plusSeconds(4)))
                .isInstanceOf(TapstateException.class);
        var revoked = MongoSrsKeyMoveRecovery.transition(attached, SrsKeyMoveRecovery.Phase.REVOKED, sealed.seal(), candidate, START.plusSeconds(3));
        assertThatThrownBy(() -> MongoSrsKeyMoveRecovery.transition(revoked, SrsKeyMoveRecovery.Phase.CONSUMED, sealed.seal(), candidate, START.plusSeconds(4)))
                .isInstanceOf(TapstateException.class);
    }

    @Test void settlementCannotOutrunItsExecutionDeadlineOrReplaceSealedFacts() {
        var sealed = MongoSrsKeyMoveRecovery.transition(prepared(false), SrsKeyMoveRecovery.Phase.SEALED, seal(), null, START.plusSeconds(1));
        var candidate = new SrsKeyMoveRecovery.Candidate(UUID.randomUUID(), WRITER, "run");
        var attached = MongoSrsKeyMoveRecovery.transition(sealed, SrsKeyMoveRecovery.Phase.ATTACHED, sealed.seal(), candidate, START.plusSeconds(2));
        var consumed = MongoSrsKeyMoveRecovery.transition(attached, SrsKeyMoveRecovery.Phase.CONSUMED, sealed.seal(), candidate, START.plusSeconds(3));
        assertThatThrownBy(() -> MongoSrsKeyMoveRecovery.transition(consumed, SrsKeyMoveRecovery.Phase.SETTLED, sealed.seal(), candidate, START.plusSeconds(1803)))
                .isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> MongoSrsKeyMoveRecovery.transition(consumed, SrsKeyMoveRecovery.Phase.SETTLED, seal(), candidate, START.plusSeconds(4)))
                .isInstanceOf(TapstateException.class);
        var settled = MongoSrsKeyMoveRecovery.transition(consumed, SrsKeyMoveRecovery.Phase.SETTLED, sealed.seal(), candidate, START.plusSeconds(4));
        var root = MongoSrsKeyMoveRecovery.with(root(), settled);
        assertThat(MongoSrsKeyMoveRecovery.trimLimit(root, 99)).isEqualTo(99);
        assertThat(MongoSrsKeyMoveRecovery.pins(root)).isFalse();
    }

    @Test void corruptOrMixedVersionRootsFailClosed() {
        var valid = MongoSrsKeyMoveRecovery.with(root(), prepared(false));
        var unknown = Document.parse(valid.toJson());
        unknown.get("keyMoveRecovery", Document.class).put("unexpected", true);
        assertThatThrownBy(() -> MongoSrsKeyMoveRecovery.read(unknown)).isInstanceOf(TapstateException.class);
        var mixed = Document.parse(valid.toJson()); mixed.put("formatVersion", 1);
        assertThatThrownBy(() -> MongoSrsRecoveryControls.read(mixed)).isInstanceOf(TapstateException.class);
        var both = Document.parse(valid.toJson()); both.put("recoveryControl", new Document());
        assertThatThrownBy(() -> MongoSrsKeyMoveRecovery.read(both)).isInstanceOf(TapstateException.class);
    }

    @Test void retainedPrefixCanStartBeforeTheIndependentConfirmedPosition() {
        var reserve = new SrsKeyMoveRecovery.Reservation("chain", UUID.randomUUID(), PIPELINE, "orders", 1, 1, 0, 20, 10,
                "a".repeat(64), "b".repeat(64), true);
        assertThat(reserve.firstRequiredPhysicalSequence()).isZero();
        assertThat(reserve.confirmedThrough()).isEqualTo(10);
    }

    private static Document root() { return MongoSrsChainStore.initialRow(CACHE, "chain", null, PRODUCER); }
    private static SrsKeyMoveRecovery.Receipt prepared(boolean quarantine) {
        var reserve = new SrsKeyMoveRecovery.Reservation("chain", UUID.randomUUID(), PIPELINE, "orders", 1, 1, 1, 10, 0,
                "a".repeat(64), "b".repeat(64), quarantine);
        return new SrsKeyMoveRecovery.Receipt(reserve, 1, SrsKeyMoveRecovery.Phase.PREPARING, START, START.plusSeconds(86_400), null, null, null);
    }
    private static SrsKeyMoveRecovery.Seal seal() {
        return new SrsKeyMoveRecovery.Seal(UUID.randomUUID(), "c".repeat(64), new SourceOrder(1, 10), 10, PRODUCER);
    }
}
