package io.tapstate.adapters.mongostore;

import io.tapstate.spi.store.PipelineRunAttempt;
import org.bson.Document;
import org.junit.jupiter.api.Test;

import java.time.Instant;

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
}
