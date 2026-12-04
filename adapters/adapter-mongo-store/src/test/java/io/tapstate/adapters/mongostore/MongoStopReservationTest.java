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
import org.junit.jupiter.params.provider.EnumSource;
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
    @EnumSource(InvalidPermit.class)
    void refusesAmbiguousOrInvalidPermitValues(InvalidPermit invalid) {
        var permit = permit();
        permit.put(invalid.field, invalid.value);
        var config = new Document("_id", "orders").append(PERMIT, permit);
        assertThatThrownBy(() -> MongoStopReservation.readPermit(config))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(failure.args()).containsEntry("field", PERMIT);
                });
    }

    private enum InvalidPermit {
        EXTRA_FIELD("extra", true),
        INT_REVISION("intentRevision", 7),
        ZERO_REVISION("intentRevision", 0L),
        INT_EPOCH("checkpointEpoch", 13),
        ZERO_EPOCH("checkpointEpoch", 0L),
        EPOCH_AT_LIMIT("checkpointEpoch", Long.MAX_VALUE - 1),
        INT_TOKEN("token", 1),
        MALFORMED_TOKEN("token", "not-a-uuid"),
        SHORT_TOKEN("token", "1-1-1-1-1"),
        UPPERCASE_TOKEN("token", TOKEN.toString().toUpperCase(java.util.Locale.ROOT)),
        OVERSIZED_TOKEN("token", "0".repeat(256));

        final String field;
        final Object value;

        InvalidPermit(String field, Object value) {
            this.field = field;
            this.value = value;
        }
    }

    @ParameterizedTest
    @EnumSource(InvalidReservation.class)
    void refusesMalformedReservationsAtTheBsonBoundary(InvalidReservation invalid) {
        var row = row();
        var reservation = row.get(RESERVATION, Document.class);
        reservation.put(invalid.field, invalid.value);
        assertThatThrownBy(() -> MongoStopReservation.read(row))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(failure.args()).containsEntry("field", invalid.reportedField);
                });
    }

    private enum InvalidReservation {
        EXTRA_FIELD("extra", true),
        UNKNOWN_VERSION("formatVersion", 2),
        NULL_PERMIT(PERMIT, null, PERMIT),
        STRING_SCOPE("scope", "orders"),
        EMPTY_SCOPE("scope", new Document()),
        BOOLEAN_EXECUTION("execution", false),
        INT_COMPLETION("completed", 1),
        EPOCH_BEFORE_COMPLETION("completed", true),
        INT_JOB_ID("jobId", 123),
        JOB_ID_WITHOUT_EXECUTION("jobId", 123L),
        INT_REBUILD_STAMP("rebuildStamp", 12),
        NEGATIVE_REBUILD_STAMP("rebuildStamp", -1L),
        OVERSIZED_SCOPE("scope", scope().append("pipelineId", "x".repeat(4096)));

        final String field;
        final Object value;
        final String reportedField;

        InvalidReservation(String field, Object value) {
            this(field, value, RESERVATION);
        }

        InvalidReservation(String field, Object value, String reportedField) {
            this.field = field;
            this.value = value;
            this.reportedField = reportedField;
        }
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
