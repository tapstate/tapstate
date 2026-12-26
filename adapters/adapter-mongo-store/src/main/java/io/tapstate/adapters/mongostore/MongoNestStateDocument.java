package io.tapstate.adapters.mongostore;

import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.IoError;
import org.bson.BSONException;
import org.bson.BsonDocument;
import org.bson.Document;
import org.bson.RawBsonDocument;
import org.bson.json.JsonMode;
import org.bson.json.JsonWriterSettings;
import org.bson.types.Binary;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Set;

/** BSON translation for the NEST byte port. The top-level version belongs to the stored row. */
final class MongoNestStateDocument {
    static final int FORMAT = 5;
    private static final Set<Integer> LEGACY_BSON = Set.of(3, 4);
    private static final JsonWriterSettings EXACT = JsonWriterSettings.builder().outputMode(JsonMode.EXTENDED).build();
    private static final Set<String> KINDS = Set.of("root", "resolver", "parked", "lookup", "references", "member", "referenceHead");

    private MongoNestStateDocument() {}

    static Document write(MongoCachePipelineAccess access, Document id, byte[] bytes) {
        try {
            var state = RawBsonDocument.parse(new String(bytes, StandardCharsets.UTF_8));
            validate(access, state);
            return new Document("_id", id).append("formatVersion", FORMAT).append("state", state);
        } catch (BSONException | org.bson.json.JsonParseException | IllegalArgumentException malformed) {
            throw new TapstateException(IoError.DOCUMENT_INVALID,
                    Map.of("id", access.scope.pipelineId(), "field", "operator-state"), null);
        }
    }

    static byte[] read(MongoCachePipelineAccess access, Document row) {
        Object version = row.get("formatVersion");
        Object state = row.get("state");
        if (!(version instanceof Integer number) || number < 1) throw access.unreadable("operator-state");
        if (number == 2) {
            if (state instanceof Binary binary && binary.getType() == 0 && javaObjectStream(binary.getData())) {
                throw rebuildRequired(access);
            }
            throw access.unreadable("operator-state");
        }
        if (number != FORMAT && !LEGACY_BSON.contains(number)) throw access.unreadable("operator-state-format-version-" + number);
        if (!(state instanceof Document document)) throw access.unreadable("operator-state");
        BsonDocument bson = document.toBsonDocument();
        validate(access, bson);
        if (LEGACY_BSON.contains(number)) throw rebuildRequired(access);
        return bson.toJson(EXACT).getBytes(StandardCharsets.UTF_8);
    }

    private static TapstateException rebuildRequired(MongoCachePipelineAccess access) {
        return new TapstateException(IoError.NEST_STATE_REBUILD_REQUIRED, Map.of("pipeline", access.scope.pipelineId()), null);
    }

    private static void validate(MongoCachePipelineAccess access, BsonDocument state) {
        if (!state.keySet().equals(Set.of("kind", "payloadVersion", "payload"))
                || !state.isString("kind") || !state.isInt32("payloadVersion"))
            throw access.unreadable("operator-state");
        var payload = state.get("payload");
        requireHeader(access, state.getString("kind").getValue(), state.getInt32("payloadVersion").getValue(),
                payload.isDocument() ? "object" : payload.isArray() ? "array" : null);
    }

    static void requireHeader(MongoCachePipelineAccess access, Object kind, Object version, Object payloadType) {
        if (!(version instanceof Integer number) || number < 1 || !(kind instanceof String name))
            throw access.unreadable("operator-state");
        if (number != 1) throw access.unreadable("operator-state-payload-version-" + number);
        if (!KINDS.contains(name) || !("references".equals(name) ? "array" : "object").equals(payloadType))
            throw access.unreadable("operator-state");
    }

    private static boolean javaObjectStream(byte[] bytes) {
        // Outer v2 and a serialization stream containing an object identify the retired codec.
        return bytes.length >= 8 && bytes[0] == (byte) 0xac && bytes[1] == (byte) 0xed
                && bytes[2] == 0 && bytes[3] == 5 && bytes[4] == 0x73 && bytes[5] == 0x72
                && (((bytes[6] & 255) << 8) | (bytes[7] & 255)) < bytes.length - 8;
    }
}
