package io.tapstate.adapters.mongostore;

import io.tapstate.core.event.Bytes;
import io.tapstate.core.event.ConvertedValue;
import org.bson.Document;
import org.bson.types.Binary;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Arrays;
import java.util.Date;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class SrsReplicaBsonTest {
    @Test
    void lookupUsesTheSameBsonTypesAsThePhysicalReplica() {
        var id = new ObjectId("000000000000000000000001");
        var utc = Instant.parse("2026-12-09T00:00:00Z");
        var payload = new Bytes((byte) 4, new byte[]{9, 11});
        var source = Map.of("keys", Arrays.asList(
                new ConvertedValue(id.toHexString(), "OBJECT_ID"), utc, payload,
                new ConvertedValue("fallback", "TEXT"), null, 17L));

        assertThat(SrsReplicaBson.queryValue(source)).isEqualTo(
                new Document("keys", Arrays.asList(id, Date.from(utc), new Binary((byte) 4, new byte[]{9, 11}),
                        "fallback", null, 17L)));
    }

    @Test
    void decodingPreservesBsonIdentityAndFiniteDecimalPrecision() {
        var id = new ObjectId("000000000000000000000002");
        var utc = Instant.parse("2026-12-09T00:00:00Z");
        var amount = new BigDecimal("33.700");
        var physical = new Document("_id", id).append("nested",
                new Document("fields", Arrays.asList(Date.from(utc), new Binary((byte) 8, new byte[]{1, 2}),
                        new Decimal128(amount), Decimal128.NaN, null, "unchanged")));

        assertThat(SrsReplicaBson.row(physical))
                .containsEntry("_id", new ConvertedValue(id.toHexString(), "OBJECT_ID"))
                .containsEntry("nested", Map.of("fields", Arrays.asList(utc, new Bytes((byte) 8, new byte[]{1, 2}),
                        amount, Double.NaN, null, "unchanged")));
    }
}
