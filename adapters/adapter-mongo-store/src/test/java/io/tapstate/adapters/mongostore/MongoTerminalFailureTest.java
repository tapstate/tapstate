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
        var claim = new Document("claimGeneration", 3L).append("executionGeneration", 4L);
        assertThat(MongoConnectionDiagnostic.bsonSize(state)).isLessThanOrEqualTo(8 * 1024);
        assertThat(encoded).doesNotContainKey("diagnostic");
        var read = MongoTerminalFailure.read(state, claim, 8);
        assertThat(read.code()).isEqualTo(failure.code());
        assertThat(read.params().keySet()).isEqualTo(params.keySet());
        assertThat(read.params().values()).allSatisfy(value -> assertThat(value).endsWith("..."));
    }
}
