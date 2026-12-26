package io.tapstate.runtime.engine.join;

import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Bytes;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.spi.store.IoError;

import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;

/**
 * The scoped byte port carries canonical Extended JSON. Placement, kind and on-disk versions
 * belong to the storage adapter. User field names are data, never BSON field names.
 */
public final class JoinStateEncoding {
    private JoinStateEncoding() {}

    public static byte[] encodeRow(Map<String, Object> row) {
        return encode("join-result", row);
    }

    @SuppressWarnings("unchecked")
    public static Map<String, Object> decodeRow(byte[] payload) {
        if (decode("join-result", payload) instanceof Map<?, ?> row) return (Map<String, Object>) row;
        throw new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "join-result", "field", "row"), null);
    }

    /** A nested key has the same compatibility rules on disk and in a replayed source event. */
    public static void requireCompatibleKeys(String pipeline, List<String> columns, byte[] payload) {
        JoinKeys.requireCompatible(pipeline, decodeRow(payload), columns);
    }

    /** Validate a recovery image already decoded from the private head or source log. */
    public static void requireCompatibleKeys(String pipeline, List<String> columns, Map<String, Object> row) {
        JoinKeys.requireCompatible(pipeline, row, columns);
    }

    static byte[] encode(String namespace, Object state) {
        try {
            var payload = switch (state) {
                case Map<?, ?> row -> row(row);
                case ReverseBucket page -> Map.of("factKeys", page.factKeys(), "furtherPages", integer(page.furtherPages()));
                case Long batch -> Map.of("batch", number(batch));
                default -> throw new IllegalArgumentException();
            };
            return JsonWriter.write(payload).getBytes(StandardCharsets.UTF_8);
        } catch (IllegalArgumentException | ClassCastException invalid) {
            throw new TapstateException(IoError.DOCUMENT_INVALID, Map.of("id", namespace, "field", "join-state"), null);
        }
    }

    private static Map<String, Object> row(Map<?, ?> row) {
        var payload = new LinkedHashMap<String, Object>();
        var fields = new ArrayList<Object>(row.size());
        payload.put("fields", fields);
        row.forEach((key, item) -> {
            if (JoinDriver.WRITTEN_IN.equals(key)) {
                String stamp = (String) item;
                int separator = stamp.lastIndexOf(':');
                if (separator < 1) throw new IllegalArgumentException();
                payload.put("writer", stamp.substring(0, separator));
                payload.put("batch", number(Long.parseLong(stamp.substring(separator + 1))));
            } else {
                fields.add(Arrays.asList(text((String) key), value(item, 0)));
            }
        });
        return payload;
    }

    static Object decode(String namespace, byte[] bytes) {
        try {
            var payload = (Map<?, ?>) JsonReader.parseUnique(new String(bytes, StandardCharsets.UTF_8));
            if (payload.containsKey("fields")) {
                var row = readMap(payload.get("fields"));
                if (row.containsKey(JoinDriver.WRITTEN_IN)) throw new IllegalArgumentException();
                if (payload.containsKey("writer") || payload.containsKey("batch")) {
                    String writer = string(payload.get("writer"));
                    if (writer.isEmpty() || writer.contains(":")) throw new IllegalArgumentException();
                    row.put(JoinDriver.WRITTEN_IN, writer + ":" + batch(payload));
                }
                return row;
            }
            if (payload.containsKey("factKeys")) {
                var keys = ((List<?>) payload.get("factKeys")).stream().map(JoinStateEncoding::string).toList();
                return new ReverseBucket(keys, (Integer) read(payload.get("furtherPages")));
            }
            return batch(payload);
        } catch (IllegalArgumentException | ClassCastException | NullPointerException | DateTimeException invalid) {
            throw new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", namespace, "field", "join-state"), null);
        }
    }

    private static long batch(Map<?, ?> payload) {
        long batch = (Long) read(payload.get("batch"));
        if (batch < 0) throw new IllegalArgumentException();
        return batch;
    }

    private static Map<String, Object> readMap(Object fields) {
        var row = new LinkedHashMap<String, Object>();
        for (Object entry : (List<?>) fields) {
            var pair = (List<?>) entry;
            if (pair.size() != 2) throw new IllegalArgumentException();
            String name = string(read(pair.getFirst()));
            if (row.containsKey(name)) throw new IllegalArgumentException();
            row.put(name, read(pair.getLast()));
        }
        return row;
    }

    private static String string(Object value) { return (String) Objects.requireNonNull(value); }
    private static Object integer(int i) { return Map.of("$numberInt", Integer.toString(i)); }
    private static Object number(long n) { return Map.of("$numberLong", Long.toString(n)); }

    private static Object text(String text) {
        if (StandardCharsets.UTF_8.newEncoder().canEncode(text)) return text;
        var bytes = java.nio.ByteBuffer.allocate(2 * text.length());
        for (int i = 0; i < text.length(); i++) bytes.putChar(text.charAt(i));
        return tag("utf16", binary((byte) 0, bytes.array()));
    }

    private static Object binary(byte subtype, byte[] data) {
        var binary = new LinkedHashMap<String, Object>();
        binary.put("base64", Base64.getEncoder().encodeToString(data));
        binary.put("subType", HexFormat.of().toHexDigits(subtype));
        return Map.of("$binary", binary);
    }

    private static Bytes bytes(Object raw) {
        var data = (Map<?, ?>) ((Map<?, ?>) raw).get("$binary");
        return new Bytes((byte) HexFormat.fromHexDigits(string(data.get("subType"))),
                Base64.getDecoder().decode(string(data.get("base64"))));
    }

    // Result identities hash the encoded bytes. Map.of iteration order can change across JVMs.
    private static Map<String, Object> tag(String type, Object value) {
        var tag = new LinkedHashMap<String, Object>();
        tag.put("type", type);
        tag.put("value", value);
        return tag;
    }

    private static Object value(Object item, int depth) {
        if (item == null) return null;
        // A nested map adds three BSON levels. Bound each segment, retaining the same typed
        // representation inside deep subtrees without changing ordinary flat rows.
        if (depth == 24 && (item instanceof Map || item instanceof Collection
                || item instanceof ConvertedValue || item.getClass().isArray())) {
            return tag("subtree", JsonWriter.write(value(item, 0)));
        }
        return switch (item) {
            case Boolean b -> b;
            case String s -> text(s);
            case Integer i -> integer(i);
            case Long n -> number(n);
            case Double d -> Map.of("$numberDouble", d.toString());
            case Float f -> tag("float", integer(Float.floatToRawIntBits(f)));
            case Byte b -> tag("byte", integer(b));
            case Short s -> tag("short", integer(s));
            case Character c -> tag("char", integer(c));
            case BigDecimal d -> tag("decimal", d.toString());
            case BigInteger n -> tag("integer", n.toString());
            case byte[] data -> binary((byte) 0, data);
            case Bytes data -> tag("bytes", binary(data.tag(), data.value()));
            case ConvertedValue c -> tag("converted", Arrays.asList(value(c.value(), depth + 1), c.originType(),
                    c.valueKind(), c.typeDescription(), c.temporalDescription()));
            case Instant t -> tag("instant", List.of(number(t.getEpochSecond()), integer(t.getNano())));
            case LocalDate d -> tag("localDate", d.toString());
            case LocalTime t -> tag("localTime", t.toString());
            case LocalDateTime t -> tag("localDateTime", t.toString());
            case OffsetDateTime t -> tag("offsetDateTime", t.toString());
            case OffsetTime t -> tag("offsetTime", t.toString());
            case ZonedDateTime t -> tag("zonedDateTime", t.toString());
            case Year y -> tag("year", y.toString());
            case UUID id -> tag("uuid", id.toString());
            case java.sql.Timestamp t -> tag("timestamp", t.toInstant().toString());
            case java.sql.Date d -> tag("sqlDate", number(d.getTime()));
            case java.sql.Time t -> tag("sqlTime", number(t.getTime()));
            case Date d -> tag("date", number(d.getTime()));
            case List<?> list -> list.stream().map(v -> value(v, depth + 1)).toList();
            case Set<?> set -> tag("set", set.stream().map(v -> value(v, depth + 1)).toList());
            case Map<?, ?> map -> tag("map", map.entrySet().stream()
                    .map(e -> Arrays.asList(text((String) e.getKey()), value(e.getValue(), depth + 1))).toList());
            default -> array(item, depth);
        };
    }

    // Resolve array types from the portable value set, never from a class name supplied by stored data.
    private static final Map<String, Class<?>> COMPONENTS = java.util.stream.Stream.<Class<?>>of(
            byte.class, boolean.class, short.class, int.class, long.class, char.class, float.class, double.class,
            Boolean.class, Byte.class, Short.class, Integer.class, Long.class, Character.class, Float.class,
            Double.class, String.class, Object.class, BigDecimal.class, BigInteger.class,
            Instant.class, LocalDate.class, LocalTime.class, LocalDateTime.class, OffsetTime.class,
            OffsetDateTime.class, ZonedDateTime.class, Year.class, UUID.class, Date.class,
            java.sql.Timestamp.class, java.sql.Date.class, java.sql.Time.class, Bytes.class,
            ConvertedValue.class, Map.class, List.class, Set.class)
            .collect(java.util.stream.Collectors.toUnmodifiableMap(Class::getName, type -> type));

    private static Class<?> component(String name) {
        int suffix = name.indexOf('[');
        if (suffix < 0) return Objects.requireNonNull(COMPONENTS.get(name));
        Class<?> type = Objects.requireNonNull(COMPONENTS.get(name.substring(0, suffix)));
        for (int i = suffix; i < name.length(); i += 2) {
            if (!name.startsWith("[]", i)) throw new IllegalArgumentException();
            type = type.arrayType();
        }
        return type;
    }

    private static Object array(Object item, int depth) {
        Class<?> component = item.getClass().componentType();
        if (component == null) throw new IllegalArgumentException();
        Class<?> leaf = component;
        while (leaf.isArray()) leaf = leaf.componentType();
        if (!COMPONENTS.containsKey(leaf.getName())) throw new IllegalArgumentException();
        int length = Array.getLength(item);
        var values = new ArrayList<>(length);
        for (int i = 0; i < length; i++) values.add(value(Array.get(item, i), depth + 1));
        var array = tag("array", values);
        array.put("component", component.getTypeName());
        return array;
    }

    private static Object read(Object item) {
        if (item == null || item instanceof String || item instanceof Boolean) return item;
        if (item instanceof List<?> list) return list.stream().map(JoinStateEncoding::read).toList();
        var document = (Map<?, ?>) item;
        if (document.size() == 1) {
            if (document.containsKey("$numberInt")) return Integer.valueOf(string(document.get("$numberInt")));
            if (document.containsKey("$numberLong")) return Long.valueOf(string(document.get("$numberLong")));
            if (document.containsKey("$numberDouble")) return Double.valueOf(string(document.get("$numberDouble")));
            var binary = bytes(item);
            if (binary.tag() != 0) throw new IllegalArgumentException();
            return binary.value();
        }
        Object raw = document.get("value");
        return switch (string(document.get("type"))) {
            case "converted" -> {
                var fields = (List<?>) raw;
                if (fields.size() != 5) throw new IllegalArgumentException();
                var carrier = new ConvertedValue(read(fields.getFirst()), (String) fields.get(1), (String) fields.get(2),
                        (String) fields.get(3), (String) fields.get(4));
                if (io.tapstate.core.event.internal.NumericCarriers.malformed(carrier)
                        || io.tapstate.core.event.internal.ClockCarriers.malformed(carrier)) throw new IllegalArgumentException();
                yield carrier;
            }
            case "instant" -> {
                var parts = (List<?>) raw;
                if (parts.size() != 2) throw new IllegalArgumentException();
                int nanos = (Integer) read(parts.getLast());
                if (nanos < 0 || nanos >= 1_000_000_000) throw new IllegalArgumentException();
                yield Instant.ofEpochSecond((Long) read(parts.getFirst()), nanos);
            }
            case "utf16" -> {
                var data = bytes(raw);
                if (data.tag() != 0 || data.value().length % 2 != 0) throw new IllegalArgumentException();
                yield java.nio.ByteBuffer.wrap(data.value()).asCharBuffer().toString();
            }
            case "float" -> Float.intBitsToFloat((Integer) read(raw));
            case "byte" -> Byte.valueOf(((Integer) read(raw)).toString());
            case "short" -> Short.valueOf(((Integer) read(raw)).toString());
            case "char" -> (char) (int) (Integer) read(raw);
            case "decimal" -> new BigDecimal(string(raw));
            case "integer" -> new BigInteger(string(raw));
            case "bytes" -> bytes(raw);
            case "localDate" -> LocalDate.parse(string(raw));
            case "localTime" -> LocalTime.parse(string(raw));
            case "localDateTime" -> LocalDateTime.parse(string(raw));
            case "offsetDateTime" -> OffsetDateTime.parse(string(raw));
            case "offsetTime" -> OffsetTime.parse(string(raw));
            case "zonedDateTime" -> ZonedDateTime.parse(string(raw));
            case "year" -> Year.parse(string(raw));
            case "uuid" -> UUID.fromString(string(raw));
            case "timestamp" -> java.sql.Timestamp.from(Instant.parse(string(raw)));
            case "sqlDate" -> new java.sql.Date((Long) read(raw));
            case "sqlTime" -> new java.sql.Time((Long) read(raw));
            case "date" -> new Date((Long) read(raw));
            case "subtree" -> read(JsonReader.parseUnique(string(raw)));
            case "set" -> {
                var list = (List<?>) read(raw);
                var set = new LinkedHashSet<>(list);
                if (set.size() != list.size()) throw new IllegalArgumentException();
                yield set;
            }
            case "array" -> {
                var component = component(string(document.get("component")));
                var list = (List<?>) raw;
                var result = Array.newInstance(component, list.size());
                for (int i = 0; i < list.size(); i++) Array.set(result, i, read(list.get(i)));
                yield result;
            }
            case "map" -> readMap(raw);
            default -> throw new IllegalArgumentException();
        };
    }
}
