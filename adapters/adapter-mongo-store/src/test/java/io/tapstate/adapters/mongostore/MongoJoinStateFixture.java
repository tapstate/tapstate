package io.tapstate.adapters.mongostore;

import io.tapstate.spi.store.OperatorPlacement;
import org.bson.Document;
import org.bson.json.JsonMode;
import org.bson.json.JsonWriterSettings;

import java.nio.charset.StandardCharsets;
import java.util.List;

final class MongoJoinStateFixture {
    private MongoJoinStateFixture() {}

    static byte[] fact(int value) {
        return payload(OperatorPlacement.Resource.JOIN_FACTS, value);
    }

    static byte[] payload(OperatorPlacement.Resource resource, int value) {
        Document payload = switch (resource) {
            case JOIN_FACTS, JOIN_DIMENSIONS -> new Document("fields", List.of(List.of("id", value)));
            case JOIN_INDEXES -> new Document("factKeys", List.of("fact")).append("furtherPages", value);
            case JOIN_WRITERS -> new Document("batch", (long) value);
            case NEST_STATE -> null;
            case AGGREGATE_STATE -> throw new AssertionError(resource);
        };
        if (payload == null) return new byte[]{(byte) value};
        return payload.toJson(JsonWriterSettings.builder().outputMode(JsonMode.EXTENDED).build())
                .getBytes(StandardCharsets.UTF_8);
    }
}
