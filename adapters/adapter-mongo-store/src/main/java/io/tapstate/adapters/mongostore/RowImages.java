package io.tapstate.adapters.mongostore;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Bytes;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.RowMapKeys;
import io.tapstate.core.event.RowDecimals;
import io.tapstate.core.event.RowValueError;
import org.bson.Document;
import org.bson.types.Binary;
import org.bson.types.Decimal128;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetTime;
import java.time.ZoneOffset;
import java.util.Date;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Row images on the way into a stored document and back out again.
 *
 * <p>A value the source connector converted travels inside a carrier -- the portable value together with
 * the name the source's own schema gave the column it came out of -- and a stored row has to give that
 * carrier back. BSON cannot write one as it stands: the carrier is a record whose value component is
 * declared {@code Object}, and a record's codec is built per component, so the write fails on the first
 * converted row with no codec for {@code Object}. Every source whose key the connector converts produces
 * one on every change, so this is the ordinary row rather than an exotic one.
 *
 * <p>Encoding a carrier as a sub-document under a reserved marker makes it writable, and the marker is
 * what tells a carrier from an ordinary nested document on the way back.
 *
 * <p><strong>The way back carries as much as the way in.</strong> A row whose carriers came back
 * flattened would have lost the declared type, and the write side reads exactly that to decide what to
 * rebuild -- so a key would be written as the text it travelled as, and nothing would report it.
 *
 * <p><strong>A binary column is the same problem without the crash.</strong> Its bytes travel in a value
 * of their own carrying the tag the source put on them, which is a record too -- but one BSON happens to
 * be able to write, field by field. It comes back as a plain map holding a driver type, so the write side
 * is handed something that is no longer bytes-with-a-tag, and nothing reports that either. It is written
 * as a BSON binary, which is what a tag and its bytes are, under a marker of its own: a binary written
 * bare could not be told from a column whose value is an ordinary byte array.
 *
 * <p><strong>Carriers are encoded wherever they sit</strong>, not only as a whole column: a document's
 * own fields and an array's elements are converted just as a top-level column is, so an encoding that
 * looked only at the top level would leave a carrier inside a nested document.
 *
 * <p>Nested documents come back as plain maps rather than as the driver's own document type, so no
 * driver type escapes the module (rule R3).
 */
final class RowImages {

    /**
     * The marker naming a carrier. Reserved rather than short on purpose: a row value may itself be a
     * document with fields of its own, and a name a source could plausibly give one of those fields would
     * be read back as a carrier.
     */
    private static final String CARRIED = "__tapstate_carried";

    /** The column's declared type, written only when the schema named one. */
    private static final String ORIGIN_TYPE = "__tapstate_originType";

    /** The marker naming a binary column's bytes, reserved for the same reason as the carrier's. */
    private static final String BINARY = "__tapstate_bytes";
    private static final String VALUE_KIND = "__tapstate_valueKind";
    private static final String TYPE_DESCRIPTION = "__tapstate_typeDescription";
    private static final String TEMPORAL_DESCRIPTION = "__tapstate_temporalDescription";
    private static final String REFERENCE_ARRAY = "ReferenceArray";
    private static final String INSTANT = "__tapstate_instant";

    private RowImages() {
    }

    /** One row image as the document to store. */
    static Document toDocument(Map<String, Object> row) {
        RowMapKeys.validate(row);
        Document document = new Document();
        row.forEach((name, value) -> document.append(name, encoded(value)));
        return document;
    }

    /** One stored image back as a row, with every carrier it held put back. */
    static Map<String, Object> toRow(Document image) {
        try {
            return decodedMap(image, false);
        } catch (java.time.format.DateTimeParseException invalid) {
            // The parser retains the original field text. The store supplies the safe record identity.
            throw new IllegalArgumentException();
        }
    }

    private static Object encoded(Object value) {
        if (value instanceof BigDecimal decimal) {
            RowDecimals.requireExact(decimal);
            // The BSON driver adjusts scales above 6176 without also limiting the
            // coefficient. Only remove the extra zeroes needed to fit 34 digits.
            int extra = decimal.precision() - 34;
            if (decimal.scale() > 6176 && extra > decimal.scale() - 6176) {
                return decimal.setScale(decimal.scale() - extra, java.math.RoundingMode.UNNECESSARY);
            }
            return decimal;
        }
        if (value instanceof ConvertedValue carrier) {
            Object payload = carrier.value();
            // Keep the BSON date older readers saw, alongside the exact local clock for replay.
            // UTC is only the driver's wire convention. The local value never acquires a zone.
            String description = carrier.typeDescription();
            Object stored = switch (carrier.valueKind()) {
                case "WideInteger" -> new BigDecimal((BigInteger) payload);
                case "LocalDateTime", "LocalDate", "LocalTime" -> bsonDate(localInstant(payload));
                case "OffsetTime" -> payload.toString();
                case null, default -> encoded(payload);
            };
            if (stored instanceof Date && payload instanceof java.time.temporal.Temporal && description == null) {
                description = payload.toString();
            }
            Document held = new Document(CARRIED, stored);
            // Written only when present, never as an explicit null: the target's way back tests this, and
            // "no declared type" and "a type spelled with no characters" must not arrive as one answer.
            if (carrier.originType() != null) {
                held.append(ORIGIN_TYPE, carrier.originType());
            }
            if (carrier.valueKind() != null) {
                held.append(VALUE_KIND, carrier.valueKind());
            }
            if (description != null) {
                held.append(TYPE_DESCRIPTION, description);
            }
            if (carrier.temporalDescription() != null) {
                held.append(TEMPORAL_DESCRIPTION, carrier.temporalDescription());
            }
            return held;
        }
        if (value instanceof java.time.Instant instant) {
            return new Document(INSTANT, instant.toString());
        }
        if (value instanceof Bytes bytes) {
            return new Document(BINARY, new Binary(bytes.tag(), bytes.value()));
        }
        if (value instanceof Map<?, ?> map) {
            Document nested = new Document();
            map.forEach((name, element) -> nested.append((String) name, encoded(element)));
            return nested;
        }
        if (value instanceof Object[] array) {
            // BSON returns ordinary arrays as lists. Retain the distinct source callback shape.
            return new Document(CARRIED, encoded(java.util.Arrays.asList(array))).append(VALUE_KIND, REFERENCE_ARRAY);
        }
        if (value instanceof List<?> list) {
            List<Object> elements = new ArrayList<>(list.size());
            for (Object element : list) {
                elements.add(encoded(element));
            }
            return elements;
        }
        return value;
    }

    private static Instant localInstant(Object value) {
        var local = switch (value) {
            case LocalDate date -> date.atStartOfDay();
            case LocalTime time -> time.atDate(LocalDate.EPOCH);
            default -> (LocalDateTime) value;
        };
        return local.toInstant(ZoneOffset.UTC);
    }

    private static Date bsonDate(Instant instant) {
        try {
            return new Date(instant.toEpochMilli());
        } catch (ArithmeticException overflow) {
            throw new TapstateException(RowValueError.LOCAL_DATE_OUT_OF_RANGE,
                    Map.of("targetType", "BSON Date"), overflow);
        }
    }

    private static Object decoded(Object value, boolean inArray) {
        // The document codec exposes subtype zero as Binary. Unbox it only inside a marked array.
        if (inArray && value instanceof Binary binary && binary.getType() == 0) return binary.getData();
        if (value instanceof Decimal128 decimal) {
            // Two different values arrive here as the driver's own decimal, and both leave as the portable
            // form the rest of the tree speaks. One is a portable exact decimal this module itself wrote:
            // BSON has a single exact-decimal type, so what went in as a BigDecimal comes back as this, and
            // turning it back is what makes the reload equal to the change that was stored.
            //
            // The other is a driver decimal that travelled bare, because the connector it came from
            // registered no conversion for it. That one is knowingly re-typed rather than handed back as
            // it came: no driver type escapes this module (rule R3), a rule the target's own class loader
            // enforces whether or not this code respects it. So a bare decimal read out of the log is the
            // portable form of the same number rather than the object the ring holds, and the same change
            // read the two ways is not equal. Nothing in the product reads a change back out -- the ring's
            // write gate parks the source read rather than evicting anything unread -- so the two readings
            // are never compared; this is the ring store's own contract being honoured.
            try {
                return decimal.bigDecimalValue();
            } catch (ArithmeticException e) {
                // A special value -- NaN, an infinity, negative zero -- has no exact decimal form at all,
                // and asking for one throws rather than answering, which would take the reload of a stored
                // change down instead of giving the row back. Only a bare one reaches this: a converted
                // special value keeps the connector's own double at the read boundary and is written as a
                // BSON double, so it never arrives as a decimal at all. The double is the portable form of
                // the same value here too.
                return decimal.doubleValue();
            }
        }
        if (value instanceof Map<?, ?> map) {
            if (map.get(CARRIED) != null) {
                String kind = (String) map.get(VALUE_KIND);
                String description = (String) map.get(TYPE_DESCRIPTION);
                Object stored = decoded(map.get(CARRIED), inArray || REFERENCE_ARRAY.equals(kind));
                if (REFERENCE_ARRAY.equals(kind)) {
                    if (!(stored instanceof List<?> elements)) throw new IllegalArgumentException();
                    return elements.toArray();
                }
                boolean local = "LocalDateTime".equals(kind) || "LocalDate".equals(kind) || "LocalTime".equals(kind);
                if (local && (!(stored instanceof Date) || description == null)) throw new IllegalArgumentException();
                // A typed raw clock also retains its descriptor alongside the exact wall time.
                String clock = description;
                if (local && description.startsWith("[")) {
                    clock = io.tapstate.core.event.internal.ClockCarriers.typedClock(description);
                } else if (local) {
                    description = null;
                }
                Object payload = switch (kind) {
                    case "WideInteger" -> ((BigDecimal) stored).toBigIntegerExact();
                    case "LocalDateTime" -> LocalDateTime.parse(clock);
                    case "LocalDate" -> LocalDate.parse(clock);
                    case "LocalTime" -> LocalTime.parse(clock);
                    case "OffsetTime" -> OffsetTime.parse((String) stored);
                    case null, default -> stored;
                };
                if (local && !localInstant(payload).truncatedTo(java.time.temporal.ChronoUnit.MILLIS)
                        .equals(((Date) stored).toInstant())) throw new IllegalArgumentException();
                var carrier = new ConvertedValue(payload, (String) map.get(ORIGIN_TYPE), kind,
                        description, (String) map.get(TEMPORAL_DESCRIPTION));
                if (io.tapstate.core.event.internal.NumericCarriers.malformed(carrier)
                        || io.tapstate.core.event.internal.ClockCarriers.malformed(carrier)) throw new IllegalArgumentException();
                return carrier;
            }
            if (map.get(INSTANT) instanceof String instant) {
                return java.time.Instant.parse(instant);
            }
            Object bytes = map.get(BINARY);
            if (bytes instanceof Binary binary) {
                return new Bytes(binary.getType(), binary.getData());
            }
            // A binary written with the tag BSON treats as the plain one is handed back as a byte array
            // rather than as a binary, so the tag has to be put back rather than read off it.
            if (bytes instanceof byte[] data) {
                return new Bytes((byte) 0, data);
            }
            return decodedMap(map, inArray);
        }
        if (value instanceof List<?> list) {
            List<Object> elements = new ArrayList<>(list.size());
            for (Object element : list) {
                elements.add(decoded(element, inArray));
            }
            return elements;
        }
        return value;
    }

    private static Map<String, Object> decodedMap(Map<?, ?> map, boolean inArray) {
        Map<String, Object> out = new LinkedHashMap<>(map.size());
        map.forEach((name, value) -> out.put(String.valueOf(name), decoded(value, inArray)));
        return out;
    }
}
