package io.tapstate.adapters.mongostore;

import io.tapstate.core.lifecycle.ObservationFailure;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import org.bson.Document;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class MongoTerminalFailureTest {
    private static final WorkloadClaimFence CLAIM = new WorkloadClaimFence(
            new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, "orders"),
            new WorkloadOwner("member", "boot"), 3, 4, 1);
    private static final Document STORED_CLAIM = new Document("claimGeneration", 3L).append("executionGeneration", 4L);

    @Test void countsUtf8AndTheEntireEnvelopeWhileRetainingTheCodeAndNamedKeys() {
        var detail = new LinkedHashMap<String, Object>();
        for (int i = 0; i < 21; i++) detail.put("long" + i, "\u4e00".repeat(4096));
        var params = new LinkedHashMap<String, String>();
        for (int i = 0; i < 12; i++) params.put("name" + i, "\u4e00".repeat(1024));
        var diagnostic = Map.<String, Object>of("params", detail);
        var failure = new ObservationFailure("test.original", params, diagnostic);
        var fittingByItself = MongoRuntimeDiagnostic.document(diagnostic);
        assertThat(MongoRuntimeDiagnostic.read(fittingByItself)).isEqualTo(diagnostic);

        var encoded = MongoTerminalFailure.encode(8, CLAIM, failure);
        var state = new Document(MongoTerminalFailure.FIELD, encoded);
        assertThat(MongoConnectionDiagnostic.bsonSize(state)).isLessThanOrEqualTo(8 * 1024);
        assertThat(encoded).doesNotContainKey("diagnostic");
        var read = MongoTerminalFailure.read(state, STORED_CLAIM, 8);
        assertThat(read.code()).isEqualTo(failure.code());
        assertThat(read.params().keySet()).isEqualTo(params.keySet());
        assertThat(read.params().values()).allSatisfy(value -> assertThat(value).endsWith("..."));
    }

    @Test void retainsThePrimaryCauseWhenOnlyTheTechnicalAttachmentIsUnreadable() {
        var primary = new ObservationFailure("test.original", Map.of("pipeline", "orders"));
        var detailed = new ObservationFailure(primary.code(), primary.params(), Map.of("truncated", true));
        var encoded = MongoTerminalFailure.encode(8, CLAIM, detailed);
        var state = new Document(MongoTerminalFailure.FIELD, encoded);
        assertThat(MongoTerminalFailure.read(state, STORED_CLAIM, 8)).isEqualTo(detailed);

        encoded.put("diagnostic", new Document("formatVersion", 1));
        assertThat(MongoTerminalFailure.read(state, STORED_CLAIM, 8)).isEqualTo(primary);
        encoded.put("diagnostic", new Document("projection", "x".repeat(256 * 1024)));
        assertThat(MongoTerminalFailure.read(state, STORED_CLAIM, 8)).isEqualTo(primary);
    }

    @Test void invalidOrOutOfScopeSummariesCannotSupplyAFailureCode() {
        var primary = new ObservationFailure("test.original", Map.of("pipeline", "orders"));
        var encoded = MongoTerminalFailure.encode(8, CLAIM, primary);
        assertThat(MongoTerminalFailure.read(new Document(), STORED_CLAIM, 8)).isNull();

        Map.<String, Object>ofEntries(
                Map.entry("formatVersion", 2), Map.entry("epoch", 7L),
                Map.entry("executionGeneration", 5L), Map.entry("claimGeneration", 4L),
                Map.entry("code", " "), Map.entry("params", new Document("pipeline", 42)))
                .forEach((name, value) -> {
                    var damaged = new Document(encoded).append(name, value);
                    var checkpoint = new Document(MongoTerminalFailure.FIELD, damaged);
                    assertThat(MongoTerminalFailure.read(checkpoint, STORED_CLAIM, 8)).as(name).isNull();
                });
        var oversized = new Document(encoded).append("params", new Document("pipeline", "x".repeat(8 * 1024)));
        assertThat(MongoTerminalFailure.read(new Document(MongoTerminalFailure.FIELD, oversized), STORED_CLAIM, 8)).isNull();
    }
}
