package io.tapstate.adapters.mongostore;

import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.StopReservation;
import io.tapstate.spi.store.StopReservation.StopPermit;
import java.util.UUID;
import java.util.stream.Stream;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MongoStopReservationTest {
    private static final String RESERVATION = "stopReservation";
    private static final String PERMIT = "stopCompletionPermit";
    private static final UUID TOKEN = UUID.fromString("01234567-89ab-cdef-0123-456789abcdef");
    private static final PipelineIntentScope SUBJECT = new PipelineIntentScope("cluster", 1L, "cache", "orders", 1L);

    @Test
    void readsAndWritesTheRetainedBsonWithTheOriginalPermitAfterCompletion() {
        var permit = new StopPermit(7L, 13L, TOKEN);
        var reservation = new StopReservation(permit, new StopReservation.Subject(null, SUBJECT, null), 12L, true);
        var completed = row();
        completed.put("epoch", 14L);
        completed.get(RESERVATION, Document.class).put("completed", true);
        // The original subject can survive replacement of the checkpoint generation.
        completed.get("scope", Document.class).put("stateGeneration", 2L);

        assertThat(MongoStopReservation.read(completed)).isEqualTo(reservation);
        assertThat(MongoStopReservation.encode(reservation)).isEqualTo(completed.get(RESERVATION));
        assertThat(MongoStopReservation.encodePermit(permit)).isEqualTo(permit());
        assertThat(MongoStopReservation.readPermit(new Document(PERMIT, permit()))).isEqualTo(permit);
        assertThat(MongoStopReservation.read(new Document())).isNull();
        assertThat(MongoStopReservation.readPermit(new Document())).isNull();
    }

    @Test
    void refusesToWriteAReservationLargerThanTheBsonLimit() {
        var scope = new PipelineIntentScope("cluster", 1, "cache", "x".repeat(4096), 1);
        var reservation = new StopReservation(new StopPermit(7L, 13L, TOKEN),
                new StopReservation.Subject(null, scope, null), null, false);

        assertThatThrownBy(() -> MongoStopReservation.encode(reservation))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_TOO_LARGE));
    }

    @ParameterizedTest
    @MethodSource("invalidPermits")
    void refusesAmbiguousOrInvalidPermitValues(String field, Object invalid) {
        var permit = permit();
        permit.put(field, invalid);
        var config = new Document("_id", "orders").append(PERMIT, permit);
        assertThatThrownBy(() -> MongoStopReservation.readPermit(config))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(failure.args()).containsEntry("field", PERMIT);
                });
    }

    private static Stream<Arguments> invalidPermits() {
        return Stream.of(Arguments.of("extra", true), Arguments.of("intentRevision", 7),
                Arguments.of("intentRevision", 0L), Arguments.of("checkpointEpoch", 13),
                Arguments.of("checkpointEpoch", 0L), Arguments.of("checkpointEpoch", Long.MAX_VALUE - 1),
                Arguments.of("token", 1), Arguments.of("token", "not-a-uuid"),
                Arguments.of("token", "1-1-1-1-1"), Arguments.of("token", TOKEN.toString().toUpperCase(java.util.Locale.ROOT)),
                Arguments.of("token", "0".repeat(256)));
    }

    @ParameterizedTest
    @MethodSource("invalidReservations")
    void refusesMalformedReservationsAtTheBsonBoundary(String field, Object invalid, String reportedField) {
        var row = row();
        var reservation = row.get(RESERVATION, Document.class);
        reservation.put(field, invalid);
        assertThatThrownBy(() -> MongoStopReservation.read(row))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(failure.args()).containsEntry("field", reportedField);
                });
    }

    private static Stream<Arguments> invalidReservations() {
        return Stream.of(Arguments.of("extra", true, RESERVATION), Arguments.of("formatVersion", 2, RESERVATION),
                Arguments.of(PERMIT, null, PERMIT), Arguments.of("scope", "orders", RESERVATION),
                Arguments.of("scope", new Document(), RESERVATION),
                Arguments.of("execution", false, RESERVATION), Arguments.of("completed", 1, RESERVATION),
                Arguments.of("completed", true, RESERVATION), Arguments.of("jobId", 123, RESERVATION),
                Arguments.of("jobId", 123L, RESERVATION), Arguments.of("rebuildStamp", 12, RESERVATION),
                Arguments.of("rebuildStamp", -1L, RESERVATION),
                Arguments.of("scope", scope().append("pipelineId", "x".repeat(4096)), RESERVATION));
    }

    @ParameterizedTest
    @MethodSource("differentScopes")
    void refusesReservationsFromOutsideTheCheckpointScope(String field, Object value) {
        var row = row();
        row.get(RESERVATION, Document.class).get("scope", Document.class).put(field, value);
        assertThatThrownBy(() -> MongoStopReservation.read(row))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
    }

    private static Stream<Arguments> differentScopes() {
        return Stream.of(Arguments.of("clusterId", "another"), Arguments.of("bindingVersion", 2L),
                Arguments.of("cacheIncarnation", "another"), Arguments.of("pipelineId", "another"),
                Arguments.of("stateGeneration", 2L));
    }

    private static Document row() {
        var reservation = new Document("formatVersion", 1).append(PERMIT, permit())
                .append("jobId", null).append("scope", scope()).append("execution", null)
                .append("rebuildStamp", 12L).append("completed", false);
        return new Document("_id", "orders").append("epoch", 13L).append("scope", scope())
                .append(RESERVATION, reservation);
    }

    private static Document permit() {
        return new Document("intentRevision", 7L).append("checkpointEpoch", 13L).append("token", TOKEN.toString());
    }

    private static Document scope() {
        return new Document("clusterId", "cluster").append("bindingVersion", 1L).append("cacheIncarnation", "cache")
                .append("pipelineId", "orders").append("stateGeneration", 1L);
    }
}
