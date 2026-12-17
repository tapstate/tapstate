package io.tapstate.adapters.mongostore;

import io.tapstate.core.alerting.AlertIntent;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.ValidationMode;
import io.tapstate.core.validation.ValidationOwner;
import io.tapstate.core.validation.ValidationRunIdentity;
import io.tapstate.spi.store.ValidationReportAdmission.Start;
import io.tapstate.spi.store.ValidationReportAdmission.Task;
import org.bson.Document;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MongoValidationSuccessHandoffStoreTest {
    private static final UUID GENERATION = UUID.fromString("e06554c2-f3dd-4c2b-9b8d-5d6a51a54cec");

    @Test void largestUtf16OriginalIdentityAndCompletionFitTheReservedBytes() {
        String maximum = "\u0800".repeat(512);
        var owner = new ValidationOwner(maximum, maximum, maximum, maximum, Long.MAX_VALUE, Long.MAX_VALUE, Long.MAX_VALUE);
        var run = new ValidationRunIdentity(owner, maximum, maximum, ValidationMode.FULL, maximum, Long.MAX_VALUE, maximum);
        var original = new Start(new Task(maximum, maximum, maximum, GENERATION), Long.MAX_VALUE, Long.MAX_VALUE - 1, maximum, run);
        var row = MongoValidationSuccessHandoffStore.reservation(original, new io.tapstate.spi.store.CacheBusinessScope(maximum, Long.MAX_VALUE - 1, maximum));
        var complete = new Document(row).append("completedAt", new Document("seconds", Instant.MAX.getEpochSecond())
                .append("nanos", Instant.MAX.getNano()));
        assertThat(MongoValidationTaskCodec.bsonBytes(complete)).isBetween(13 * 1024, MongoValidationSuccessHandoffStore.RESERVATION_BYTES);
        assertThat(MongoValidationAdmissionStore.decodeIdentity(row.get("original", Document.class))).isEqualTo(original);
        assertThat(MongoValidationSuccessHandoffStore.key(original)).hasSize(64);
        var recreated = new Start(new Task(maximum, maximum, maximum, UUID.randomUUID()), original.configurationRevision(),
                original.sequence(), original.commandId(), original.run());
        assertThat(MongoValidationSuccessHandoffStore.key(recreated)).isNotEqualTo(MongoValidationSuccessHandoffStore.key(original));
    }

    @Test void targetCountAndExactBsonBudgetBoundEachBatch() {
        var start = start("cluster", "run");
        int overhead = MongoValidationTaskCodec.bsonBytes(new Document("payload", ""));
        var target = new Document("payload", "x".repeat(AlertIntent.MAX_BYTES - overhead));
        assertThat(MongoValidationTaskCodec.bsonBytes(target)).isEqualTo(AlertIntent.MAX_BYTES);
        var batch = MongoValidationSuccessHandoffStore.batch(start, 0, Collections.nCopies(15, target));
        assertThat(MongoValidationTaskCodec.bsonBytes(batch)).isBetween(15 * AlertIntent.MAX_BYTES, MongoValidationSuccessHandoffStore.MAX_BATCH_BYTES);
        assertThatThrownBy(() -> MongoValidationSuccessHandoffStore.batch(start, 0, Collections.nCopies(16, target)))
                .isInstanceOf(TapstateException.class);
        var small = new Document("target", "receiver");
        assertThat(MongoValidationSuccessHandoffStore.batch(start, 0, Collections.nCopies(100, small)).getList("targets", Document.class)).hasSize(100);
        assertThatThrownBy(() -> MongoValidationSuccessHandoffStore.batch(start, 0, Collections.nCopies(101, small)))
                .isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> MongoValidationSuccessHandoffStore.batch(start, 0, List.of(new Document("oversize", target))))
                .isInstanceOf(TapstateException.class);
    }

    static Start start(String cluster, String run) {
        var owner = new ValidationOwner(cluster, "pipeline", "node", "boot", 1, 1, 1);
        return new Start(new Task(cluster, "pipeline", "task", GENERATION), 1, 1, "command-" + run,
                new ValidationRunIdentity(owner, "task", run, ValidationMode.FULL, "spec", 1, "comparison"));
    }
}
