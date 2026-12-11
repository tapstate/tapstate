package io.tapstate.adapters.mongostore;

import org.bson.Document;
import org.bson.json.JsonMode;
import org.bson.json.JsonWriterSettings;
import org.bson.types.Binary;

import java.nio.charset.StandardCharsets;
import java.util.List;

/** A typed lookup payload for tests of the Mongo state port's fencing and batching. */
final class MongoNestStateFixture {
    private static final JsonWriterSettings EXACT = JsonWriterSettings.builder().outputMode(JsonMode.EXTENDED).build();

    private MongoNestStateFixture() {}

    static byte[] nestState(int... values) {
        var payload = new byte[values.length];
        for (int i = 0; i < values.length; i++) payload[i] = (byte) values[i];
        return nestState(payload);
    }

    static byte[] nestState(byte[] values) {
        var payload = new Document("type", "map").append("value", List.of(List.of("bytes", new Binary(values))));
        return new Document("kind", "lookup").append("payloadVersion", 1).append("payload", payload)
                .toJson(EXACT)
                .getBytes(StandardCharsets.UTF_8);
    }

}
