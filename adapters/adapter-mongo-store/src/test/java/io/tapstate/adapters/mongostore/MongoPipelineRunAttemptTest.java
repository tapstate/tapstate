package io.tapstate.adapters.mongostore;

import io.tapstate.spi.store.PipelineRunAttempt;
import java.time.Instant;
import org.bson.Document;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class MongoPipelineRunAttemptTest {
    @Test
    void storesThePseudonymWithTheAttemptButNeverCarriesItIntoAnUnconsentedRetry() {
        var time = Instant.parse("2026-01-01T00:00:00Z");
        var dimensions = PipelineRunAttempt.Dimensions.EMPTY;
        String user = "a".repeat(64);
        var attempt = PipelineRunAttempt.started(time, null, dimensions, user);
        var document = MongoPipelineRunAttempt.document(attempt);
        var restored = MongoPipelineRunAttempt.decode(new Document(MongoPipelineRunAttempt.FIELD, document));
        assertThat(restored).isEqualTo(attempt);

        var sameUserRetry = PipelineRunAttempt.started(time.plusSeconds(1), restored.afterFailedStop(), dimensions, user);
        assertThat(sameUserRetry.operationId()).isEqualTo(attempt.operationId());
        assertThat(sameUserRetry.attemptId()).isNotEqualTo(attempt.attemptId());
        var deniedRetry = PipelineRunAttempt.started(time.plusSeconds(1), restored.afterFailedStop(), dimensions, null);
        assertThat(deniedRetry.analyticsUserId()).isNull();
        assertThat(deniedRetry.operationId()).isNotEqualTo(attempt.operationId());
        var differentUserRetry = PipelineRunAttempt.started(time.plusSeconds(1), restored.afterFailedStop(), dimensions,
                "b".repeat(64));
        assertThat(differentUserRetry.operationId()).isNotEqualTo(attempt.operationId());

        document.remove("analyticsUserId");
        var legacy = MongoPipelineRunAttempt.decode(new Document(MongoPipelineRunAttempt.FIELD, document));
        assertThat(legacy.attemptId()).isEqualTo(attempt.attemptId());
        assertThat(legacy.analyticsUserId()).isNull();
    }
}
