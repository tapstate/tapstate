package io.tapstate.adapters.pdk;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.codec.FromTapValueCodec;
import io.tapdata.entity.codec.FromTapValueCodecV2;
import io.tapdata.entity.codec.filter.TapCodecsFilterManager;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.value.*;
import io.tapdata.entity.utils.JsonParser;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.event.Bytes;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.RowDecimals;
import io.tapstate.spi.sink.internal.SourceNumbers;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BinaryOperator;
import java.util.function.BiFunction;
import java.util.function.Supplier;

/** Runs the PDK conversion contract while keeping its objects inside the adapter. */
final class PdkValueConversions {
    static final String EXACT_NUMBER = "ExactNumber";
    private static final Map<Integer, java.util.function.IntFunction<DateTime>> TIME_ORIGINS = timeOrigins();
    private static final Map<String, Supplier<TapValue<?, ?>>> VALUES = Map.ofEntries(
            Map.entry("TapArrayValue", TapArrayValue::new), Map.entry("TapBinaryValue", TapBinaryValue::new),
            Map.entry("TapBooleanValue", TapBooleanValue::new), Map.entry("TapDateValue", TapDateValue::new),
            Map.entry("TapDateTimeValue", TapDateTimeValue::new), Map.entry("TapMapValue", TapMapValue::new),
            Map.entry("TapNumberValue", TapNumberValue::new), Map.entry("TapStringValue", TapStringValue::new),
            Map.entry("TapFloatValue", TapFloatValue::new), Map.entry("TapDoubleValue", TapDoubleValue::new),
            Map.entry("TapTimeValue", TapTimeValue::new), Map.entry("TapYearValue", TapYearValue::new),
            Map.entry("TapMoneyValue", TapMoneyValue::new), Map.entry("TapJsonValue", TapJsonValue::new),
            Map.entry("TapXmlValue", TapXmlValue::new), Map.entry("TapRawValue", TapRawValue::new),
            Map.entry("TapInputStreamValue", TapInputStreamValue::new));

    private static final Map<Class<?>, String> VALUE_KINDS = valueKinds();
    private static final Map<Class<?>, String> TYPE_KINDS = typeKinds();
    private static final ClassValue<String> CANONICAL_KINDS = new ClassValue<>() {
        @Override
        protected String computeValue(Class<?> type) {
            for (Class<?> base = type; base != null; base = base.getSuperclass()) {
                String kind = VALUE_KINDS.get(base);
                if (kind != null) return kind;
            }
            return "";
        }
    };
    private final TapCodecsRegistry codecs;
    private final PdkConversionManager source;
    private final PdkConversionManager target;

    private final boolean replica;

    PdkValueConversions(TapCodecsRegistry codecs) {
        this(codecs, false);
    }

    PdkValueConversions(TapCodecsRegistry codecs, boolean replica) {
        this.replica = replica;
        this.codecs = java.util.Objects.requireNonNull(codecs, "codecs");
        source = new PdkConversionManager(codecs);
        target = new PdkConversionManager(new RetainingTargetCodecs(codecs));
    }

    TapCodecsRegistry codecs() {
        return codecs;
    }

    /** An absent row image stays absent rather than becoming an empty document. */
    Optional<Map<String, Object>> read(Map<String, Object> row, PdkRowSchema schema, BiFunction<Object, String, String> origin,
            BinaryOperator<Object> compatibility) {
        if (row == null) {
            return Optional.empty();
        }
        try (PdkSourceRow converted = new PdkSourceRow(row)) {
            source.transformToTapValueMap(converted, schema.fields());
            ReadContext context = new ReadContext(schema, origin, compatibility, converted);
            converted.carryFields((key, value) -> carry(value, row.get(key), key, key, context));
            return Optional.of(converted);
        }
    }

    private record ReadContext(PdkRowSchema schema, BiFunction<Object, String, String> origin,
            BinaryOperator<Object> compatibility, PdkSourceRow originals) { }

    private static Object carry(Object value, Object original, String path, String schemaPath, ReadContext context) {
        value = context.originals().current(value, original, schemaPath);
        if (value instanceof TapValue<?, ?> tap) {
            return carryTapValue(tap, original, path, schemaPath, context);
        }
        if (value instanceof Map<?, ?> map) {
            return carryMap(map, original, path, schemaPath, context);
        }
        if (value instanceof Collection<?> collection) {
            return carryList(collection, original, schemaPath, context);
        }
        if (value instanceof Object[] array) {
            return PdkContainerValues.array(array, (key, index, child) ->
                    carry(child, context.originals().slot(array, index, child,
                                    original instanceof Object[] source && index < source.length ? source[index] : child),
                            null, schemaPath + ".#" + index, context));
        }
        if (value instanceof BigDecimal decimal) return RowDecimals.requireExact(decimal);
        if (value instanceof Number number) return SourceNumbers.carry(number);
        return value instanceof java.time.temporal.Temporal time ? carryTime(time, null, false, null) : value;
    }

    // The legacy getter of a standard exact number exposes only its approximate Double view.
    static Object payloadValue(TapValue<?, ?> tap) {
        return tap.getClass() == TapNumberValue.class ? ((TapNumberValue) tap).numberValue() : tap.getValue();
    }

    static String valueKind(TapValue<?, ?> tap) {
        String kind = CANONICAL_KINDS.get(tap.getClass());
        return kind.isEmpty() ? TYPE_KINDS.get(tap.tapTypeClass()) : kind;
    }

    static Supplier<TapValue<?, ?>> containerFactory(TapValue<?, ?> tap) {
        String kind = valueKind(tap);
        return switch (kind) {
            case "TapRawValue", "TapMapValue", "TapArrayValue" -> VALUES.get(kind);
            case null, default -> null;
        };
    }

    private static Object carryTapValue(TapValue<?, ?> tap, Object original, String path,
            String schemaPath, ReadContext context) {
        var bound = context.originals().original(tap, original);
        // A nested numeric view is bound to its PDK prototype. Keep the scalar
        // that reached this occurrence through the enclosing codec instead.
        if (!(original instanceof Number && bound instanceof TapValue<?, ?>)) original = bound;
        Object payload = payloadValue(tap);
        var innerBox = context.originals().slot(tap, null, payload, null);
        if (innerBox != null) payload = context.originals().current(payload, innerBox, schemaPath);
        if (payload == null) {
            Object fallback = original instanceof TapValue<?, ?> previous ? previous.getOriginValue() : original;
            return fallback == null ? null : carry(fallback, fallback, path, schemaPath, context);
        }
        if (original != null) {
            payload = context.compatibility().apply(original, payload);
        }
        if (payload instanceof BigDecimal decimal) RowDecimals.requireExact(decimal);
        Object originalPayload = original instanceof TapValue<?, ?> previous ? payloadValue(previous) : original;
        String temporal = payload instanceof DateTime time ? describeTime(time) : null;
        String kind = valueKind(tap);
        boolean raw = "TapRawValue".equals(kind);
        boolean rawBox = raw && original instanceof TapValue<?, ?> previous && "TapRawValue".equals(valueKind(previous));
        // Resolve connector-defined wrappers before marking current numbers. A retained
        // TapNumberValue with a Double payload may already have lost precision.
        boolean exact = "TapNumberValue".equals(kind) && payload instanceof Number;
        // Some source codecs expose only the ordinary number's Double view. Keep
        // the input itself in this case, but honor a different conversion result.
        if (exact && payload instanceof Double view && original instanceof Number source
                && (source instanceof Long || source instanceof Integer || source instanceof Short
                        || source instanceof Byte || source instanceof Float || source instanceof BigDecimal
                        || source instanceof java.math.BigInteger)
                && Double.compare(source.doubleValue(), view) == 0) payload = source;
        boolean wideInteger = payload instanceof java.math.BigInteger integer && integer.bitLength() >= Long.SIZE;
        Object portable = (rawBox || wideInteger || exact) && payload instanceof Number number
                ? SourceNumbers.carry(number)
                : portablePayload(payload, originalPayload, path, schemaPath, context);
        if (exact) kind = EXACT_NUMBER;
        // Older readers recursively unwrap unknown kinds. Their TapRawValue path would
        // otherwise hand the inner physical-number carrier to a connector as a raw object.
        if (raw && portable instanceof ConvertedValue inner && SourceNumbers.marked(inner)) {
            kind = "RawNumber";
        }
        // The PDK flattens array indexes when finding fields. An element must not inherit
        // the container's declared database type when the schema cannot name the element.
        TapField field = positionalElement(schemaPath) ? null
                : context.schema().fields().get(TapCodecsFilterManager.fieldName(schemaPath));
        boolean matches = field != null && tap.tapTypeClass().isInstance(field.getTapType());
        var type = tap.getTapType();
        if (type == null && matches) {
            // Already-converted values are skipped by the PDK filter and may inherit their
            // type from the table. Read that metadata without modifying a connector-owned value.
            type = field.getTapType();
        }
        String declared = declaredType(tap, matches ? field : null, original, path, context);
        if (raw && payload instanceof java.time.temporal.Temporal time
                && !(time instanceof Instant)) {
            Object carried = carryTime(time, declared, rawBox && type == null, context.schema().description(type));
            if (carried instanceof ConvertedValue) return carried;
        }
        return new ConvertedValue(portable, TapEventCodec.portableOriginType(originalPayload, portable, declared), kind,
                context.schema().description(type), temporal);
    }

    private static Object portablePayload(Object payload, Object original, String path,
            String schemaPath, ReadContext context) {
        if (payload instanceof DateTime time) {
            return time.isContainsIllegal() ? time.getIllegalDate() : time.toInstant();
        }
        if (payload instanceof ByteData bytes) {
            return new Bytes(bytes.getType(), bytes.getValue());
        }
        // A connector-converted scalar already has its own carrier and reverse codec.
        if (payload instanceof Number number) return SourceNumbers.logical(number);
        if (payload instanceof ZonedDateTime time) return time.toInstant();
        if (payload instanceof OffsetDateTime time) return time.toInstant();
        if (payload instanceof java.time.temporal.Temporal) return payload;
        return carry(payload, original, path, schemaPath, context);
    }

    private static String declaredType(TapValue<?, ?> tap, TapField field, Object original,
            String path, ReadContext context) {
        // A detached numeric source box still declares its own type inside an array.
        boolean copiedNumber = original instanceof TapValue<?, ?> source
                && switch (valueKind(source)) {
                    case "TapNumberValue", "TapFloatValue", "TapDoubleValue" -> valueKind(source).equals(valueKind(tap));
                    case null, default -> false;
                };
        if (tap.getOriginType() != null && (path != null || copiedNumber || !context.originals().wasConverted(tap))) {
            return tap.getOriginType();
        }
        if (field != null) {
            return field.getDataType();
        }
        return original == null ? null : context.origin().apply(original, path);
    }

    private static Map<?, ?> carryMap(Map<?, ?> map, Object original, String path,
            String schemaPath, ReadContext context) {
        Map<?, ?> source = original instanceof Map<?, ?> raw ? raw : Map.of();
        Map<?, ?> result = PdkContainerValues.map(map, (key, index, element) -> carry(element,
                context.originals().slot(map, key, element, source.get(key)),
                path == null || !(key instanceof String) ? null : path + "." + key,
                PdkContainerValues.childPath(schemaPath, key, index), context));
        // Driver container classes are needed by source codecs, but cannot cross loader boundaries.
        return result.getClass().getClassLoader() == null ? result : new LinkedHashMap<>(result);
    }

    private static Collection<?> carryList(Collection<?> collection, Object original,
            String schemaPath, ReadContext context) {
        List<?> source = original instanceof List<?> raw ? raw : List.of();
        Collection<?> result = PdkContainerValues.collection(collection, (key, index, element) ->
                carry(element, context.originals().slot(collection, index, element,
                                index < source.size() ? source.get(index) : null),
                        null, schemaPath + ".#" + index, context));
        return result.getClass().getClassLoader() == null ? result : new ArrayList<>(result);
    }

    // Keep the comparison instant separate from the source zone. Local values have no instant.
    private static Object carryTime(java.time.temporal.Temporal value, String origin, boolean untypedRaw,
            String rawDescriptor) {
        String kind = switch (value) {
            case ZonedDateTime ignored -> untypedRaw ? "RawZonedDateTime" : "ZonedDateTime";
            case OffsetDateTime ignored -> untypedRaw ? "RawOffsetDateTime" : "OffsetDateTime";
            case LocalDateTime ignored -> "LocalDateTime";
            case LocalDate ignored -> "LocalDate";
            case LocalTime ignored -> "LocalTime";
            case OffsetTime ignored -> "OffsetTime";
            default -> null;
        };
        if (kind == null) return value;
        var zone = value.query(java.time.temporal.TemporalQueries.zone());
        String clock = zone == null || value instanceof OffsetTime ? null : zone.getId();
        // Older row-key encoders reject temporal descriptors. Only a typed raw
        // clock packs its PDK descriptor with the original zone or wall time.
        String description = rawDescriptor == null ? clock
                : JsonWriter.write(List.of(clock == null ? value.toString() : clock, rawDescriptor));
        return new ConvertedValue(clock == null ? value : Instant.from(value), origin, kind, description, null);
    }

    /** Preserve the distinction between an absent image and a present, empty document. */
    Optional<Map<String, Object>> write(Map<String, Object> row,
            java.util.function.Function<ConvertedValue, Object> legacy) {
        return write(row, Map.of(), legacy);
    }

    Optional<Map<String, Object>> write(Map<String, Object> row, Map<String, TapField> targetFields,
            java.util.function.Function<ConvertedValue, Object> legacy) {
        if (row == null) {
            return Optional.empty();
        }
        Map<String, Object> restored = new LinkedHashMap<>(row.size());
        row.forEach((key, value) -> {
            Object targetValue = restore(value, legacy);
            restored.put(key, replica ? replicaValue(targetValue) : targetValue);
        });
        target.transformFromTapValueMap(restored, null, targetFields);
        return Optional.of(restored);
    }

    // Zero dates have no instant. Keep the exact text already carried by the source
    // when writing an internal replica. User targets still receive their own codec.
    private static Object replicaValue(Object value) {
        if (value instanceof TapValue<?, ?> tap && tap.getValue() instanceof DateTime time
                && time.isContainsIllegal()) {
            String text = time.getIllegalDate();
            if ("0000-00-00".equals(text) || text != null && text.startsWith("0000-00-00 ")) return text;
        }
        return value;
    }

    private static final class RetainingTargetCodecs extends TapCodecsRegistry {
        private final TapCodecsRegistry delegate;

        private RetainingTargetCodecs(TapCodecsRegistry delegate) {
            this.delegate = delegate;
        }

        @Override
        public <T extends TapValue<?, ?>> FromTapValueCodecV2<T> getCustomFromTapValueCodecV2(Class<T> type) {
            var codec = delegate.getCustomFromTapValueCodecV2(type);
            if (codec == null) {
                return null;
            }
            return (value, field) -> retain(value, codec.fromTapValue(value, field));
        }

        @Override
        public <T extends TapValue<?, ?>> FromTapValueCodec<T> getCustomFromTapValueCodec(Class<T> type) {
            return retaining(delegate.getCustomFromTapValueCodec(type));
        }

        @Override
        public <T extends TapValue<?, ?>> FromTapValueCodec<T> getDefaultFromTapValueCodec(Class<T> type) {
            var codec = delegate.getDefaultFromTapValueCodec(type);
            if (TapNumberValue.class.equals(type) && codec != null) {
                return value -> {
                    Object payload = payloadValue(value);
                    // The default codec can narrow to the range of a sampled field.
                    if (value.getOriginValue() instanceof Number original) return original;
                    if (payload instanceof Number && !(payload instanceof Double)) return payload;
                    return retain(value, codec.fromTapValue(value));
                };
            }
            return retaining(codec);
        }

        private static <T extends TapValue<?, ?>> FromTapValueCodec<T> retaining(FromTapValueCodec<T> codec) {
            if (codec == null) {
                return null;
            }
            return value -> retain(value, codec.fromTapValue(value));
        }

        private static Object retain(TapValue<?, ?> value, Object result) {
            // A codec returning null must not drop the portable value or its container.
            return result != null ? result : originalPayload(value);
        }
    }

    private static Object originalPayload(TapValue<?, ?> value) {
        if (value instanceof TapNumberValue && value.getOriginValue() instanceof Number original) return original;
        return payloadValue(value);
    }

    private static Object restore(Object value, java.util.function.Function<ConvertedValue, Object> legacy) {
        if (value instanceof BigDecimal decimal) return RowDecimals.requireExact(decimal);
        if (value instanceof java.math.BigInteger integer && integer.bitLength() >= Long.SIZE) {
            return SourceNumbers.exactDecimal(integer);
        }
        if (value instanceof ConvertedValue carrier) {
            return restoreCarrier(carrier, legacy);
        }
        if (value instanceof Map<?, ?> map) {
            return new TapMapValue(restoreMap(map, legacy));
        }
        if (value instanceof Collection<?> collection) {
            return new TapArrayValue(restoreList(collection, legacy));
        }
        if (value instanceof Object[] array) return restoreArray(array, legacy);
        return value;
    }

    private static Object[] restoreArray(Object[] array, java.util.function.Function<ConvertedValue, Object> legacy) {
        return PdkContainerValues.array(array, (key, index, child) -> restore(child, legacy));
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private static Object restoreCarrier(ConvertedValue carrier,
            java.util.function.Function<ConvertedValue, Object> legacy) {
        if (carrier.value() instanceof BigDecimal decimal) RowDecimals.requireExact(decimal);
        if (SourceNumbers.marked(carrier)) return SourceNumbers.restore(carrier);
        // Retained values may predate both the kind field and the wide-integer marker.
        if (carrier.value() instanceof java.math.BigInteger integer && integer.bitLength() >= Long.SIZE) {
            carrier = new ConvertedValue(SourceNumbers.exactDecimal(integer), carrier.originType(),
                    carrier.valueKind(), carrier.typeDescription(), carrier.temporalDescription());
        }
        if (carrier.valueKind() == null) {
            var payload = carrier.value();
            if (payload instanceof Map<?, ?> || payload instanceof Collection<?> || payload instanceof Object[]
                    || payload instanceof ConvertedValue) return restore(payload, legacy);
            return legacy.apply(carrier);
        }
        boolean exact = EXACT_NUMBER.equals(carrier.valueKind());
        Supplier<TapValue<?, ?>> factory = switch (carrier.valueKind()) {
            case EXACT_NUMBER -> TapNumberValue::new;
            case "RawNumber" -> TapRawValue::new;
            default -> VALUES.get(carrier.valueKind());
        };
        if (factory == null) {
            String clock = carrier.typeDescription();
            String descriptor = null;
            if (clock != null && clock.startsWith("[") && switch (carrier.valueKind()) {
                case "ZonedDateTime", "OffsetDateTime", "LocalDateTime", "LocalDate", "LocalTime", "OffsetTime" -> true;
                default -> false;
            }) {
                var parts = (List<?>) JsonReader.parseUnique(clock);
                clock = (String) parts.getFirst();
                descriptor = (String) parts.getLast();
            }
            Object time = switch (carrier.valueKind()) {
                case "ZonedDateTime", "RawZonedDateTime" ->
                        ((Instant) carrier.value()).atZone(ZoneId.of(clock));
                case "OffsetDateTime", "RawOffsetDateTime" ->
                        ((Instant) carrier.value()).atOffset(ZoneOffset.of(clock));
                case "LocalDateTime", "LocalDate", "LocalTime", "OffsetTime" -> carrier.value();
                default -> null;
            };
            if (time != null) {
                var raw = new TapRawValue(time);
                raw.setOriginType(carrier.originType());
                if (descriptor != null) {
                    raw.setTapType(parser().fromJson(descriptor, io.tapdata.entity.schema.type.TapRaw.class));
                }
                return raw;
            }
            // A newer producer may know a kind this runtime does not. Keep the portable payload
            // usable without loading source-side classes or guessing a target driver type.
            return restore(carrier.value(), legacy);
        }
        TapValue tap = factory.get();
        // A compatibility correction can preserve an exact numeric value wider than the PDK box.
        if (exact) {
            var number = (Number) restorePayload(carrier, legacy);
            // The PDK number box accepts Long and Double for narrow primitives.
            // Keep their source representation for the default reverse conversion.
            var supported = number instanceof java.math.BigInteger ? number : SourceNumbers.logical(number);
            ((TapNumberValue) tap).setNumberValue(supported);
            if (supported != number || number instanceof Double) tap.setOriginValue(number);
        } else if (tap instanceof TapNumberValue && !(carrier.value() instanceof Double)) {
            return carrier.value();
        } else {
            tap.setValue(restorePayload(carrier, legacy));
        }
        tap.setOriginType(carrier.originType());
        if (carrier.typeDescription() != null) {
            tap.setTapType((io.tapdata.entity.schema.type.TapType)
                    parser().fromJson(carrier.typeDescription(), tap.tapTypeClass()));
        }
        return tap;
    }

    private static Object restorePayload(ConvertedValue carrier,
            java.util.function.Function<ConvertedValue, Object> legacy) {
        if (carrier.temporalDescription() != null) {
            return restoreTime(carrier.temporalDescription(), carrier.valueKind());
        }
        Object payload = carrier.value();
        if (payload instanceof ConvertedValue inner) {
            // Only the outer codec runs. Restore the inner payload exactly as a
            // standalone value, including a narrow number kept on its PDK box.
            var restored = restoreCarrier(inner, legacy);
            return restored instanceof TapValue<?, ?> box ? originalPayload(box) : restored;
        }
        if (payload instanceof Bytes bytes) {
            return new ByteData(bytes.tag(), bytes.value());
        }
        if (payload instanceof Map<?, ?> map) {
            return restoreMap(map, legacy);
        }
        if (payload instanceof Collection<?> collection) {
            return restoreList(collection, legacy);
        }
        if (payload instanceof Object[] array) return restoreArray(array, legacy);
        return payload;
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private static Map<String, Object> restoreMap(Map<?, ?> map,
            java.util.function.Function<ConvertedValue, Object> legacy) {
        Map<Object, Object> result = new LinkedHashMap<>(map.size());
        map.forEach((key, value) -> result.put(key, restore(value, legacy)));
        // TapMapValue's generic signature is narrower than portable nested maps. The host's
        // iterator retains these key objects without casting or changing their representation.
        return (Map) result;
    }

    private static List<Object> restoreList(Collection<?> collection,
            java.util.function.Function<ConvertedValue, Object> legacy) {
        List<Object> result = new ArrayList<>(collection.size());
        collection.forEach(value -> result.add(restore(value, legacy)));
        return result;
    }

    private static Map<Class<?>, String> valueKinds() {
        Map<Class<?>, String> result = new LinkedHashMap<>();
        VALUES.forEach((kind, factory) -> result.put(factory.get().getClass(), kind));
        return Map.copyOf(result);
    }

    private static Map<Class<?>, String> typeKinds() {
        Map<Class<?>, String> result = new LinkedHashMap<>();
        VALUES.forEach((kind, factory) -> result.put(factory.get().tapTypeClass(), kind));
        return Map.copyOf(result);
    }

    private static JsonParser parser() {
        return PdkJsonProvider.parser();
    }

    private static boolean positionalElement(String path) {
        String last = path.substring(path.lastIndexOf('.') + 1);
        return last.length() > 1 && last.charAt(0) == '#'
                && last.substring(1).chars().allMatch(Character::isDigit);
    }

    private static String describeTime(DateTime time) {
        // DateTime also exposes mutable JavaScript Date properties. Serializing all its bean
        // getters and invoking their setters on read rounds nanoseconds through getTime().
        Map<String, Object> state = new LinkedHashMap<>();
        state.put("seconds", time.getSeconds());
        state.put("nano", time.getNano());
        state.put("fraction", time.getFraction());
        state.put("origin", time.getOriginType());
        state.put("zone", time.getTimeZone() == null ? null : time.getTimeZone().getID());
        state.put("illegal", time.isContainsIllegal() ? time.getIllegalDate() : null);
        state.put("bytes", time.getOriginBytes() == null ? null
                : java.util.Base64.getEncoder().encodeToString(time.getOriginBytes()));
        return parser().toJson(state);
    }

    private static DateTime restoreTime(String description, String valueKind) {
        Map<String, Object> state = parser().fromJsonObject(description);
        DateTime result;
        if (state.get("illegal") instanceof String illegal) {
            String kind = switch (valueKind) {
                case "TapDateValue" -> DateTime.DATE_TYPE;
                case "TapTimeValue" -> DateTime.TIME_TYPE;
                case "TapYearValue" -> DateTime.YEAR_TYPE;
                default -> DateTime.DATETIME_TYPE;
            };
            // The constructor consumes raw component separators, while getIllegalDate exposes
            // formatted text. Invert those separators and verify the representation is unchanged.
            result = new DateTime(illegal.replace(' ', '-').replace(':', '-').replace('.', '-'), kind);
            if (!illegal.equals(result.getIllegalDate())) {
                throw new IllegalArgumentException("unsupported stored illegal temporal representation");
            }
        } else {
            var constructor = TIME_ORIGINS.get(((Number) state.get("origin")).intValue());
            int fraction = ((Number) state.get("fraction")).intValue();
            // Unknown origin representations still have an exact portable clock. Use a known
            // fractional representation rather than ask the PDK to reconstruct an unknown driver.
            result = constructor == null ? new DateTime(java.math.BigDecimal.ZERO, fraction)
                    : constructor.apply(fraction);
            result.setSeconds(((Number) state.get("seconds")).longValue());
            result.setNano(((Number) state.get("nano")).intValue());
        }
        if (state.get("zone") instanceof String zone) {
            result.setTimeZone(java.util.TimeZone.getTimeZone(zone));
        }
        if (state.get("bytes") instanceof String bytes) {
            result.setOriginBytes(java.util.Base64.getDecoder().decode(bytes));
        }
        return result;
    }

    private static Map<Integer, java.util.function.IntFunction<DateTime>> timeOrigins() {
        // Read origin identifiers from the PDK constructors rather than duplicating its private
        // constants. Rebuild the original representation, then restore its exact clock fields.
        List<java.util.function.IntFunction<DateTime>> constructors = List.of(
                fraction -> new DateTime(), fraction -> new DateTime(Instant.EPOCH),
                fraction -> new DateTime(Instant.EPOCH.atZone(java.time.ZoneOffset.UTC)),
                fraction -> new DateTime(new java.util.Date(0)),
                fraction -> new DateTime(new java.sql.Date(0)),
                fraction -> new DateTime(new java.sql.Time(0)),
                fraction -> new DateTime(java.sql.Timestamp.from(Instant.EPOCH)),
                fraction -> new DateTime(java.math.BigDecimal.ZERO, fraction),
                fraction -> new DateTime(0L, fraction), fraction -> new DateTime(0L),
                fraction -> new DateTime(java.time.LocalDateTime.ofInstant(Instant.EPOCH, java.time.ZoneOffset.UTC)));
        Map<Integer, java.util.function.IntFunction<DateTime>> result = new LinkedHashMap<>();
        constructors.forEach(constructor -> result.put(constructor.apply(3).getOriginType(), constructor));
        return Map.copyOf(result);
    }
}
