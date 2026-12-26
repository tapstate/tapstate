package io.tapstate.adapters.mongostore;

import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.OperatorPlacement;
import org.bson.BsonDocument;
import org.bson.Document;
import org.bson.RawBsonDocument;
import org.bson.json.JsonMode;
import org.bson.json.JsonWriterSettings;
import org.bson.types.Binary;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Set;

/** Version and validate the cold Join payload at the original placement. */
final class MongoJoinStateDocument {
    static final int FORMAT = 4;
    private static final JsonWriterSettings EXACT = JsonWriterSettings.builder().outputMode(JsonMode.EXTENDED).build();
    private static final Set<String> HEADER = Set.of("kind", "payloadVersion", "payload");

    private MongoJoinStateDocument() {}

    static String kind(OperatorPlacement.Resource resource) {
        return switch (resource) {
            case JOIN_FACTS -> "fact";
            case JOIN_DIMENSIONS -> "dimension";
            case JOIN_INDEXES -> "reverse";
            case JOIN_WRITERS -> "writer";
            case NEST_STATE, AGGREGATE_STATE -> null;
        };
    }

    static Document write(MongoCachePipelineAccess access, Document id, String kind, byte[] bytes) {
        try {
            var payload = RawBsonDocument.parse(new String(bytes, StandardCharsets.UTF_8));
            if (!valid(kind, payload)) throw new IllegalArgumentException();
            var state = new Document("kind", kind).append("payloadVersion", 1).append("payload", payload);
            return new Document("_id", id).append("formatVersion", FORMAT).append("state", state);
        } catch (org.bson.BSONException | org.bson.json.JsonParseException | IllegalArgumentException invalid) {
            throw new TapstateException(IoError.DOCUMENT_INVALID,
                    Map.of("id", access.scope.pipelineId(), "field", "join-state"), null);
        }
    }

    static byte[] read(MongoCachePipelineAccess access, String kind, Document row) {
        var version = row.get("formatVersion");
        if (Integer.valueOf(1).equals(version) && row.get("state") instanceof Binary binary
                && binary.getType() == 0 && javaObject(binary.getData())) {
            throw new TapstateException(IoError.JOIN_STATE_REBUILD_REQUIRED,
                    Map.of("pipeline", access.scope.pipelineId()), null);
        }
        boolean previous = Integer.valueOf(3).equals(version);
        if ((!previous && !Integer.valueOf(FORMAT).equals(version)) || !(row.get("state") instanceof Document state)
                || !HEADER.equals(state.keySet()) || !kind.equals(state.get("kind"))
                || !Integer.valueOf(1).equals(state.get("payloadVersion"))
                || !(state.get("payload") instanceof Document payload)) {
            throw access.unreadable("join-state-version");
        }
        var bson = payload.toBsonDocument();
        if (!valid(kind, bson)) throw access.unreadable("join-state");
        if (previous) throw new TapstateException(IoError.JOIN_STATE_REBUILD_REQUIRED,
                Map.of("pipeline", access.scope.pipelineId()), null);
        return bson.toJson(EXACT).getBytes(StandardCharsets.UTF_8);
    }

    private static boolean valid(String kind, BsonDocument payload) {
        return switch (kind) {
            case "fact" -> payload.isArray("fields") && (payload.size() == 1
                    || payload.size() == 3 && payload.isString("writer") && payload.isInt64("batch"));
            case "dimension" -> payload.size() == 1 && payload.isArray("fields");
            case "reverse" -> payload.size() == 2 && payload.isArray("factKeys") && payload.isInt32("furtherPages");
            case "writer" -> payload.size() == 1 && payload.isInt64("batch");
            default -> throw new IllegalArgumentException();
        };
    }

    // Identify the retired ObjectOutputStream envelope without instantiating any stored class.
    private static boolean javaObject(byte[] bytes) {
        return bytes.length > 8 && bytes[0] == (byte) 0xac && bytes[1] == (byte) 0xed
                && bytes[2] == 0 && bytes[3] == 5 && bytes[4] == 0x73 && bytes[5] == 0x72
                && (((bytes[6] & 255) << 8) | (bytes[7] & 255)) < bytes.length - 8;
    }
}
