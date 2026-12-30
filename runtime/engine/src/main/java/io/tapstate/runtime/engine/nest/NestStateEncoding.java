package io.tapstate.runtime.engine.nest;

import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Bytes;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.spi.store.IoError;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;
import java.util.function.Function;

/**
 * The private cold-state schema. The byte port carries Extended JSON so the Mongo adapter can
 * store the document as BSON without exposing driver classes to the execution ring.
 */
final class NestStateEncoding {
    private static final int VERSION = 1;

    private NestStateEncoding() {}

    static byte[] encode(Object state) {
        return switch (state) {
            case NestMember member -> encoded("member", doc("chain", text(member.chain()), "order", order(member.order()),
                    "owner", value(member.owner()), "relation", value(member.relation())));
            case RootAssembly root -> encoded("root", root.coldState());
            case ResolverState resolver -> encoded("resolver", resolver.coldState());
            case ParkedSubtree parked -> encoded("parked", parked(parked));
            case Map<?, ?> row -> encoded("lookup", value(row));
            case NestReferencePages.Split head -> encoded("referenceHead",
                    doc("members", array(head, NestStateEncoding::value)));
            case Set<?> references -> encoded("references", array(references, NestStateEncoding::value));
            default -> throw unsupported(state);
        };
    }

    static Object decode(String namespace, byte[] bytes) {
        try {
            var state = fields(JsonReader.parseUnique(new String(bytes, StandardCharsets.UTF_8)));
            int version = state.integer("payloadVersion");
            if (version != VERSION) throw unreadable(namespace, "operator-state-payload-version-" + version);
            Object payload = state.get("payload");
            return switch (state.text("kind")) {
                case "member" -> {
                    var record = fields(payload);
                    yield new NestMember(record.text("chain"), requiredOrder(record.get("order")),
                            tuple(record.get("owner")), row(record.get("relation")));
                }
                case "root" -> RootAssembly.fromColdState(fields(payload));
                case "resolver" -> ResolverState.fromColdState(fields(payload));
                case "parked" -> parked(fields(payload));
                case "lookup" -> Objects.requireNonNull(row(payload));
                case "referenceHead" -> new NestReferencePages.Split(set(readArray(
                        fields(payload).get("members"), NestStateEncoding::readValue)));
                case "references" -> set(readArray(payload, NestStateEncoding::readValue));
                default -> throw new IllegalArgumentException();
            };
        } catch (IllegalArgumentException | ClassCastException | IndexOutOfBoundsException | NullPointerException
                 | DateTimeException invalid) {
            throw unreadable(namespace, "operator-state");
        }
    }

    static byte[] encodeRoute(Object key) {
        return JsonWriter.write(value(key)).getBytes(StandardCharsets.UTF_8);
    }

    static Object decodeRoute(byte[] bytes) {
        return readValue(JsonReader.parseUnique(new String(bytes, StandardCharsets.UTF_8)));
    }

    private static byte[] encoded(String kind, Object payload) {
        return JsonWriter.write(doc("kind", kind, "payloadVersion", i32(VERSION), "payload", payload))
                .getBytes(StandardCharsets.UTF_8);
    }

    static TapstateException unreadable(String id, String field) {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", id, "field", field), null);
    }

    private static TapstateException unsupported(Object value) {
        return new TapstateException(NestError.STATE_VALUE_NOT_SERIALIZABLE,
                Map.of("type", value.getClass().getName()), null);
    }

    static Map<String, Object> doc(Object... fields) {
        var document = new LinkedHashMap<String, Object>();
        for (int i = 0; i < fields.length; i += 2) document.put((String) fields[i], fields[i + 1]);
        return document;
    }

    static Map<String, String> i32(int value) { return Map.of("$numberInt", Integer.toString(value)); }
    static Map<String, String> i64(long value) { return Map.of("$numberLong", Long.toString(value)); }

    static <T, U> List<U> array(Collection<T> values, Function<T, U> encode) {
        return values.stream().map(encode).toList();
    }

    static <T> List<T> readArray(Object value, Function<Object, T> decode) {
        return ((List<?>) value).stream().map(decode).toList();
    }

    static <T> Set<T> set(List<T> values) {
        var set = new LinkedHashSet<>(values);
        if (set.size() != values.size()) throw new IllegalArgumentException();
        return set;
    }

    static <K, V> List<List<Object>> entries(Map<K, V> map, Function<K, Object> key, Function<V, Object> value) {
        return map.entrySet().stream()
                .map(entry -> Arrays.asList(key.apply(entry.getKey()), value.apply(entry.getValue()))).toList();
    }

    static <K, V> Map<K, V> map(Object value, Function<Object, K> key, Function<Object, V> read) {
        var result = new LinkedHashMap<K, V>();
        for (Object entry : (List<?>) value) {
            var pair = (List<?>) entry;
            if (pair.size() != 2) throw new IllegalArgumentException();
            K name = key.apply(pair.get(0));
            if (result.containsKey(name)) throw new IllegalArgumentException();
            result.put(name, read.apply(pair.get(1)));
        }
        return result;
    }

    static List<String> strings(Object value) { return readArray(value, NestStateEncoding::string); }

    static String string(Object value) { return Objects.requireNonNull((String) (value instanceof String ? value : readValue(value))); }

    @SuppressWarnings("unchecked")
    static List<Object> tuple(Object value) { return (List<Object>) Objects.requireNonNull(readValue(value)); }

    @SuppressWarnings("unchecked")
    static Map<String, Object> row(Object value) {
        if (value == null) return null;
        Map<?, ?> map = (Map<?, ?>) Objects.requireNonNull(readValue(value));
        map.keySet().forEach(NestStateEncoding::string);
        return (Map<String, Object>) map;
    }

    static Fields fields(Object value) { return new Fields((Map<?, ?>) Objects.requireNonNull(value)); }

    record Fields(Map<?, ?> document) {
        Object get(String name) {
            if (!document.containsKey(name)) throw new IllegalArgumentException();
            return document.get(name);
        }

        String text(String name) { return string(get(name)); }
        boolean bool(String name) { return (boolean) get(name); }
        int integer(String name) { return readInt(get(name)); }
        long number(String name) { return readLong(get(name)); }
        Fields fields(String name) { return NestStateEncoding.fields(get(name)); }
    }

    static int readInt(Object value) { return Integer.parseInt(fields(value).text("$numberInt")); }
    static long readLong(Object value) { return Long.parseLong(fields(value).text("$numberLong")); }

    static Object order(SourceOrder value) {
        return value == null ? null : doc("epoch", i64(value.epoch()), "sequence", i64(value.seq()));
    }

    static SourceOrder readOrder(Object value) {
        if (value == null) return null;
        var fields = fields(value);
        return new SourceOrder(fields.number("epoch"), fields.number("sequence"));
    }

    static SourceOrder requiredOrder(Object value) { return Objects.requireNonNull(readOrder(value)); }

    static Object positions(Map<String, ChainPosition> positions) {
        return entries(positions, NestStateEncoding::text, point -> doc("order", order(point.order()), "token", value(point.token())));
    }

    static Map<String, ChainPosition> readPositions(Object value) {
        return map(value, name -> (String) readValue(name), point -> {
            var fields = fields(point);
            return new ChainPosition(readOrder(fields.get("order")), (String) readValue(fields.get("token")));
        });
    }

    static Object orders(Map<String, SourceOrder> orders) {
        return entries(orders, NestStateEncoding::text, NestStateEncoding::order);
    }

    static Map<String, SourceOrder> readOrders(Object value) {
        return map(value, NestStateEncoding::string, NestStateEncoding::requiredOrder);
    }

    static Object element(NestElement element) {
        return doc("ref", ref(element.ref()), "row", value(element.fields()), "order", order(element.order()),
                "positions", positions(element.positions()), "movedFrom", ref(element.movedFrom()),
                "departed", element.departed(), "selection", element.selection());
    }

    static NestElement readElement(Object encoded) {
        var fields = fields(encoded);
        return new NestElement(readRef(fields.get("ref")), row(fields.get("row")),
                requiredOrder(fields.get("order")), readPositions(fields.get("positions")),
                readRef(fields.get("movedFrom")), fields.bool("departed"), fields.document().containsKey("selection") && fields.bool("selection"));
    }

    private static Object ref(ElementRef ref) {
        return ref == null ? null : doc("path", array(ref.pathId(), NestStateEncoding::text), "parent", value(ref.parentIdentity()),
                "key", value(ref.elementKey()), "identity", value(ref.identity()));
    }

    private static ElementRef readRef(Object encoded) {
        if (encoded == null) return null;
        var fields = fields(encoded);
        return new ElementRef(strings(fields.get("path")), readValue(fields.get("parent")),
                tuple(fields.get("key")), readValue(fields.get("identity")));
    }

    private static Object parked(ParkedSubtree subtree) {
        var transfer = subtree.transfer();
        return doc("changes", array(subtree.changes(), NestStateEncoding::element), "batches", i32(subtree.batches()),
                "transfer", transfer == null ? null : doc("move", move(transfer.move()), "history", history(transfer.history())));
    }

    private static ParkedSubtree parked(Fields fields) {
        var transfer = fields.get("transfer");
        return new ParkedSubtree(readArray(fields.get("changes"), NestStateEncoding::readElement), fields.integer("batches"),
                transfer == null ? null : new ParkedSubtree.Transfer(move(fields(transfer).fields("move")),
                        readHistory(fields(transfer).get("history"))));
    }

    private static Object move(ParkedSubtree.Move move) {
        var ticket = move.ticket();
        return doc("from", value(move.from()), "to", value(move.to()), "order", order(move.order()),
                "member", ticket.member().toString(), "mailbox", ticket.mailbox().toString(), "sequence", i64(ticket.sequence()));
    }

    private static ParkedSubtree.Move move(Fields fields) {
        return new ParkedSubtree.Move(tuple(fields.get("from")), tuple(fields.get("to")),
                requiredOrder(fields.get("order")), new RootMoveAcks.Ticket(UUID.fromString(fields.text("member")),
                UUID.fromString(fields.text("mailbox")), fields.number("sequence")));
    }

    static Object history(NestOutputHistory history) {
        return history == null ? null : doc("version", i32(history.version()), "outputs", entries(history.outputs(),
                target -> doc("node", text(target.node()), "table", text(target.table()), "origin", text(target.origin()),
                        "key", array(target.key(), NestStateEncoding::text), "conflicts", array(target.conflicts(), NestStateEncoding::text)),
                last -> doc("visible", last.visible(), "values", value(last.values()), "positions", positions(last.positions()))));
    }

    static NestOutputHistory readHistory(Object encoded) {
        if (encoded == null) return null;
        var fields = fields(encoded);
        return new NestOutputHistory(fields.integer("version"), map(fields.get("outputs"), target -> {
            var t = fields(target);
            return new NestBinding.OutputTarget(t.text("node"), t.text("table"), t.text("origin"),
                    strings(t.get("key")), strings(t.get("conflicts")));
        }, last -> {
            var l = fields(last);
            return new NestOutputHistory.Last(l.bool("visible"), row(l.get("values")), readPositions(l.get("positions")));
        }));
    }

    /**
     * User maps are encoded as ordered pairs, so arbitrary column names cannot be mistaken for
     * metadata or Extended JSON types. Only values with no exact BSON scalar need a tag.
     */
    static Object value(Object value) { return value(value, 0); }

    private static Object value(Object value, int depth) {
        if (value == null) return null;
        if (depth == 24 && (value instanceof Map || value instanceof Collection
                || value instanceof ConvertedValue || value.getClass().isArray())) {
            return tagged("subtree", JsonWriter.write(value(value, 0)));
        }
        return switch (value) {
            case String s -> text(s);
            case Boolean b -> b;
            case Integer i -> i32(i);
            case Long l -> i64(l);
            case Double d -> Map.of("$numberDouble", d.toString());
            case Short s -> tagged("short", i32(s));
            case Byte b -> tagged("byte", i32(b));
            case Float f -> tagged("float", i32(Float.floatToRawIntBits(f)));
            case BigDecimal d -> tagged("decimal", d.toString());
            case BigInteger i -> tagged("integer", i.toString());
            case Character c -> tagged("char", i32(c));
            case Bytes bytes -> tagged("bytes", binary(bytes.tag(), bytes.value()));
            case byte[] bytes -> binary((byte) 0, bytes);
            case ConvertedValue converted -> doc("type", "converted", "value", value(converted.value(), depth + 1),
                    "origin", text(converted.originType()), "kind", text(converted.valueKind()),
                    "description", text(converted.typeDescription()), "temporal", text(converted.temporalDescription()));
            case Instant instant -> doc("type", "instant", "seconds", i64(instant.getEpochSecond()), "nanos", i32(instant.getNano()));
            case LocalDate date -> tagged("localDate", date.toString());
            case LocalTime time -> tagged("localTime", time.toString());
            case LocalDateTime at -> tagged("localDateTime", at.toString());
            case OffsetTime time -> tagged("offsetTime", time.toString());
            case OffsetDateTime at -> tagged("offsetDateTime", at.toString());
            case ZonedDateTime at -> tagged("zonedDateTime", at.toString());
            case Year year -> tagged("year", year.toString());
            case UUID uuid -> tagged("uuid", uuid.toString());
            case java.sql.Timestamp timestamp -> tagged("sqlTimestamp", value(timestamp.toInstant()));
            case java.sql.Date date -> tagged("sqlDate", i64(date.getTime()));
            case java.sql.Time time -> tagged("sqlTime", i64(time.getTime()));
            case Date date -> tagged("date", i64(date.getTime()));
            case List<?> list -> array(list, item -> value(item, depth + 1));
            case Set<?> set -> tagged("set", array(set, item -> value(item, depth + 1)));
            case Map<?, ?> map -> tagged("map", entries(map, item -> value(item, depth + 1), item -> value(item, depth + 1)));
            default -> {
                if (!value.getClass().isArray()) throw unsupported(value);
                yield encodedArray(value, depth);
            }
        };
    }

    private static Object encodedArray(Object value, int depth) {
        Class<?> component = value.getClass().componentType();
        String kind = component.getTypeName();
        Class<?> leaf = component;
        while (leaf.isArray()) leaf = leaf.componentType();
        if (!ARRAY_TYPES.containsKey(leaf.getName())) throw unsupported(value);
        int size = java.lang.reflect.Array.getLength(value);
        var items = new ArrayList<>(size);
        for (int i = 0; i < size; i++) items.add(value(java.lang.reflect.Array.get(value, i), depth + 1));
        return doc("type", "array", "component", kind, "value", items);
    }

    private static final Map<String, Class<?>> ARRAY_TYPES = java.util.stream.Stream.<Class<?>>of(
            byte.class, boolean.class, short.class, int.class, long.class, char.class, float.class, double.class,
            Boolean.class, Byte.class, Short.class, Integer.class, Long.class, Character.class, Float.class,
            Double.class, String.class, Object.class, BigDecimal.class, BigInteger.class,
            Instant.class, LocalDate.class, LocalTime.class, LocalDateTime.class, OffsetTime.class,
            OffsetDateTime.class, ZonedDateTime.class, Year.class, UUID.class, Date.class,
            java.sql.Timestamp.class, java.sql.Date.class, java.sql.Time.class, Bytes.class,
            ConvertedValue.class, Map.class, List.class, Set.class)
            .collect(java.util.stream.Collectors.toUnmodifiableMap(Class::getName, type -> type));

    private static Class<?> component(String name) {
        int dimensions = name.indexOf('[');
        if (dimensions < 0) return Objects.requireNonNull(ARRAY_TYPES.get(name));
        Class<?> type = Objects.requireNonNull(ARRAY_TYPES.get(name.substring(0, dimensions)));
        for (int i = dimensions; i < name.length(); i += 2) {
            if (!name.startsWith("[]", i)) throw new IllegalArgumentException();
            type = type.arrayType();
        }
        return type;
    }

    private static Object readArrayValue(String kind, Object raw) {
        Class<?> component = component(kind);
        var items = (List<?>) raw;
        var value = java.lang.reflect.Array.newInstance(component, items.size());
        for (int i = 0; i < items.size(); i++) java.lang.reflect.Array.set(value, i, readValue(items.get(i)));
        return value;
    }

    private static Object tagged(String type, Object value) { return doc("type", type, "value", value); }

    private static Object text(String value) {
        if (value == null) return null;
        for (int i = 0; i < value.length(); i++) {
            char unit = value.charAt(i);
            if (!Character.isSurrogate(unit)) continue;
            if (Character.isHighSurrogate(unit) && i + 1 < value.length()
                    && Character.isLowSurrogate(value.charAt(i + 1))) {
                i++;
                continue;
            }
            // BSON strings are UTF-8. Preserve non-scalar UTF-16 exactly when a connector supplied it.
            var units = java.nio.ByteBuffer.allocate(2 * value.length());
            for (int j = 0; j < value.length(); j++) units.putChar(value.charAt(j));
            return tagged("utf16", binary((byte) 0, units.array()));
        }
        return value;
    }

    private static String readText(Object raw) {
        var bytes = readBinary(fields(raw));
        if (bytes.tag() != 0 || (bytes.value().length & 1) != 0) throw new IllegalArgumentException();
        return java.nio.ByteBuffer.wrap(bytes.value()).asCharBuffer().toString();
    }

    private static Object binary(byte subtype, byte[] bytes) {
        return Map.of("$binary", doc("base64", Base64.getEncoder().encodeToString(bytes),
                "subType", HexFormat.of().toHexDigits(subtype)));
    }

    private static Bytes readBinary(Fields encoded) {
        var binary = encoded.fields("$binary");
        return new Bytes((byte) HexFormat.fromHexDigits(binary.text("subType")),
                Base64.getDecoder().decode(binary.text("base64")));
    }

    static Object readValue(Object value) {
        return switch (value) {
            case null -> null;
            case String s -> s;
            case Boolean b -> b;
            // Match the routing tuple representation used by NestKeys. Hazelcast keys compare
            // serialized data, so another List implementation would miss an already resident root.
            case List<?> list -> Collections.unmodifiableList(new ArrayList<>(
                    readArray((Object) list, NestStateEncoding::readValue)));
            case Map<?, ?> map -> {
                var data = fields(map);
                if (map.size() == 1) {
                    yield switch (string(map.keySet().iterator().next())) {
                        case "$numberInt" -> readInt(value);
                        case "$numberLong" -> readLong(value);
                        case "$numberDouble" -> Double.parseDouble(data.text("$numberDouble"));
                        case "$binary" -> {
                            Bytes bytes = readBinary(data);
                            if (bytes.tag() != 0) throw new IllegalArgumentException();
                            yield bytes.value();
                        }
                        default -> throw new IllegalArgumentException();
                    };
                }
                String type = data.text("type");
                if ("instant".equals(type)) yield Instant.ofEpochSecond(data.number("seconds"), data.integer("nanos"));
                if ("converted".equals(type)) {
                    yield new ConvertedValue(readValue(data.get("value")), (String) readValue(data.get("origin")),
                            (String) readValue(data.get("kind")), (String) readValue(data.get("description")), (String) readValue(data.get("temporal")));
                }
                Object raw = data.get("value");
                yield switch (type) {
                    case "subtree" -> readValue(JsonReader.parseUnique(string(raw)));
                    case "array" -> readArrayValue(data.text("component"), raw);
                    case "utf16" -> readText(raw);
                    case "short" -> Short.parseShort(Integer.toString(readInt(raw)));
                    case "byte" -> Byte.parseByte(Integer.toString(readInt(raw)));
                    case "float" -> Float.intBitsToFloat(readInt(raw));
                    case "decimal" -> new BigDecimal(string(raw));
                    case "integer" -> new BigInteger(string(raw));
                    case "char" -> (char) readInt(raw);
                    case "bytes" -> readBinary(fields(raw));
                    case "localDate" -> LocalDate.parse(string(raw));
                    case "localTime" -> LocalTime.parse(string(raw));
                    case "localDateTime" -> LocalDateTime.parse(string(raw));
                    case "offsetTime" -> OffsetTime.parse(string(raw));
                    case "offsetDateTime" -> OffsetDateTime.parse(string(raw));
                    case "zonedDateTime" -> ZonedDateTime.parse(string(raw));
                    case "year" -> Year.parse(string(raw));
                    case "uuid" -> UUID.fromString(string(raw));
                    case "sqlTimestamp" -> java.sql.Timestamp.from((Instant) readValue(raw));
                    case "sqlDate" -> new java.sql.Date(readLong(raw));
                    case "sqlTime" -> new java.sql.Time(readLong(raw));
                    case "date" -> new Date(readLong(raw));
                    case "set" -> set(readArray(raw, NestStateEncoding::readValue));
                    case "map" -> map(raw, NestStateEncoding::readValue, NestStateEncoding::readValue);
                    default -> throw new IllegalArgumentException();
                };
            }
            default -> throw new IllegalArgumentException();
        };
    }
}
