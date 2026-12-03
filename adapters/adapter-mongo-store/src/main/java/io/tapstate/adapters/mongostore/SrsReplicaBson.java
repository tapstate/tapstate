package io.tapstate.adapters.mongostore;

import io.tapstate.core.event.Bytes;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.RowMapKeys;
import org.bson.Document;
import org.bson.types.Binary;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;

import java.time.Instant;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** BSON values in physical PDK-written replica rows. */
final class SrsReplicaBson {
    private SrsReplicaBson() { }

    static Object queryValue(Object value) {
        return switch (value) {
            case ConvertedValue converted when "OBJECT_ID".equals(converted.originType()) ->
                    new ObjectId((String) converted.value());
            case ConvertedValue converted -> queryValue(converted.value());
            case Bytes bytes -> new Binary(bytes.tag(), bytes.value());
            case Instant instant -> Date.from(instant);
            case Map<?, ?> map -> {
                var document = new Document();
                map.forEach((key, element) -> document.append(RowMapKeys.requireString(key, "$"), queryValue(element)));
                yield document;
            }
            case List<?> list -> list.stream().map(SrsReplicaBson::queryValue).toList();
            case null, default -> value;
        };
    }

    static Map<String, Object> row(Document document) {
        var row = new LinkedHashMap<String, Object>();
        document.forEach((key, value) -> row.put(key, portable(value)));
        return row;
    }

    private static Object portable(Object value) {
        return switch (value) {
            case ObjectId id -> new ConvertedValue(id.toHexString(), "OBJECT_ID");
            case Binary binary -> new Bytes(binary.getType(), binary.getData());
            case Date date -> date.toInstant();
            case Decimal128 decimal -> portableDecimal(decimal);
            case Document document -> row(document);
            case List<?> list -> list.stream().map(SrsReplicaBson::portable).toList();
            case null, default -> value;
        };
    }

    private static Object portableDecimal(Decimal128 decimal) {
        try {
            return decimal.bigDecimalValue();
        } catch (ArithmeticException noExactDecimal) {
            return decimal.doubleValue();
        }
    }
}
