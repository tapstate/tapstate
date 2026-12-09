package io.tapstate.runtime.srs;

import io.tapstate.core.event.Bytes;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.RowMapKeys;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.Serializable;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/** Canonical logical row encoding shared by snapshot, replay and replica lookup. */
public final class RowKeyV1 {
    private static final byte[] PREFIX = "srs-row-key-v1\0".getBytes(StandardCharsets.US_ASCII);
    private final List<Field> fields;

    private static final class Field {
        private final String name;
        private final byte[] utf8;

        private Field(String name) {
            this.name = name;
            this.utf8 = name.getBytes(StandardCharsets.UTF_8);
        }
    }

    private RowKeyV1(Collection<String> fieldNames) {
        fields = fieldNames.stream().map(Field::new)
                .sorted((left, right) -> Arrays.compareUnsigned(left.utf8, right.utf8)).toList();
        if (fields.stream().map(field -> field.name).distinct().count() != fields.size()) {
            throw new IllegalArgumentException("duplicate row field");
        }
    }

    /** Prepares field order and UTF-8 names for rows whose top-level model is fixed. */
    public static RowKeyV1 forFields(Collection<String> fieldNames) {
        return new RowKeyV1(List.copyOf(fieldNames));
    }

    /** Returns the full 32-byte SHA-256 identity without materializing the encoded row. */
    public byte[] key(Map<String, ?> row) {
        Objects.requireNonNull(row, "row");
        MessageDigest digest = sha256();
        digest.update(PREFIX);
        write(new DataOutputStream(new DigestOutputStream(OutputStream.nullOutputStream(), digest)), row);
        return digest.digest();
    }

    public static byte[] digest(Map<String, ?> row) {
        return forFields(row.keySet()).key(row);
    }

    /** Returns the version's row bytes, excluding its digest domain prefix. */
    public static byte[] encode(Map<String, ?> row) {
        Objects.requireNonNull(row, "row");
        var bytes = new ByteArrayOutputStream();
        forFields(row.keySet()).write(new DataOutputStream(bytes), row);
        return bytes.toByteArray();
    }

    /** A confirmed logical ObjectId, supplied by the source type adapter. */
    public record ObjectId(byte[] bytes) implements Serializable {
        public ObjectId {
            bytes = bytes.clone();
            if (bytes.length != 12) throw new IllegalArgumentException("ObjectId requires 12 bytes");
        }

        @Override public byte[] bytes() { return bytes.clone(); }

        @Override public boolean equals(Object other) {
            return other instanceof ObjectId id && Arrays.equals(bytes, id.bytes);
        }

        @Override public int hashCode() { return Arrays.hashCode(bytes); }

        @Override public String toString() { return "ObjectId[length=" + bytes.length + "]"; }
    }

    /** The boundary translates this typed failure to its table diagnostic. */
    public static final class UnsupportedValueException extends IllegalArgumentException {
        private final String path;
        private final String logicalType;

        private UnsupportedValueException(String path, String logicalType) {
            super("Unsupported row-key value at " + path + " (" + logicalType + ")");
            this.path = path;
            this.logicalType = logicalType;
        }

        public String path() { return path; }
        public String logicalType() { return logicalType; }
    }

    private void write(DataOutputStream out, Map<String, ?> row) {
        try {
            writeObject(out, row, "$", fields);
        } catch (IOException impossible) {
            throw new IllegalStateException("in-memory row encoding failed", impossible);
        }
    }

    private static void writeValue(DataOutputStream out, Object value, String path) throws IOException {
        if (value instanceof ConvertedValue converted) {
            writeConverted(out, converted, path);
        } else if (value == null) {
            out.writeByte(0x00);
        } else if (value instanceof Boolean flag) {
            out.writeByte(0x01);
            out.writeByte(flag ? 1 : 0);
        } else if (value instanceof Byte || value instanceof Short || value instanceof Integer || value instanceof Long) {
            writeInteger(out, BigInteger.valueOf(((Number) value).longValue()));
        } else if (value instanceof BigInteger integer) {
            writeInteger(out, integer);
        } else if (value instanceof BigDecimal decimal) {
            BigDecimal normalized = decimal.signum() == 0 ? BigDecimal.ZERO : decimal.stripTrailingZeros();
            out.writeByte(0x03);
            out.writeInt(normalized.scale());
            writeBytes(out, normalized.unscaledValue().toByteArray());
        } else if (value instanceof Float number) {
            out.writeByte(0x04);
            out.writeInt(Float.floatToIntBits(number));
        } else if (value instanceof Double number) {
            out.writeByte(0x05);
            out.writeLong(Double.doubleToLongBits(number));
        } else if (value instanceof String string) {
            out.writeByte(0x06);
            writeBytes(out, string.getBytes(StandardCharsets.UTF_8));
        } else if (value instanceof byte[] bytes) {
            writeBinary(out, (byte) 0, bytes);
        } else if (value instanceof Bytes bytes) {
            writeBinary(out, bytes.tag(), bytes.value());
        } else if (value instanceof LocalDate date) {
            out.writeByte(0x08);
            out.writeLong(date.toEpochDay());
        } else if (value instanceof LocalTime time) {
            out.writeByte(0x09);
            out.writeLong(time.toNanoOfDay());
        } else if (value instanceof LocalDateTime time) {
            out.writeByte(0x0a);
            out.writeLong(time.toLocalDate().toEpochDay());
            out.writeLong(time.toLocalTime().toNanoOfDay());
        } else if (value instanceof Instant instant) {
            writeInstant(out, instant);
        } else if (value instanceof OffsetDateTime time) {
            writeInstant(out, time.toInstant());
        } else if (value instanceof ZonedDateTime time) {
            writeInstant(out, time.toInstant());
        } else if (value instanceof UUID uuid) {
            out.writeByte(0x0c);
            out.writeLong(uuid.getMostSignificantBits());
            out.writeLong(uuid.getLeastSignificantBits());
        } else if (value instanceof ObjectId objectId) {
            out.writeByte(0x0d);
            out.write(objectId.bytes);
        } else if (value instanceof Map<?, ?> object) {
            writeObject(out, object, path, null);
        } else if (value instanceof List<?> array) {
            writeArray(out, array, path);
        } else if (value instanceof Object[] array) {
            writeArray(out, Arrays.asList(array), path);
        } else {
            throw new UnsupportedValueException(path, value.getClass().getName());
        }
    }

    private static void writeConverted(DataOutputStream out, ConvertedValue value, String path) throws IOException {
        String kind = value.valueKind();
        if ("OBJECT_ID".equals(value.originType())) {
            try {
                var id = new ObjectId(java.util.HexFormat.of().parseHex((String) value.value()));
                writeValue(out, id, path);
            } catch (IllegalArgumentException | ClassCastException invalid) {
                throw new UnsupportedValueException(path, "OBJECT_ID");
            }
        } else if ("TapFloatValue".equals(kind) && value.value() instanceof Number number) {
            writeValue(out, number.floatValue(), path);
        } else if ("TapDoubleValue".equals(kind) && value.value() instanceof Number number) {
            writeValue(out, number.doubleValue(), path);
        } else if (value.temporalDescription() != null) {
            // A portable instant alone cannot recover the source's local calendar components.
            throw new UnsupportedValueException(path, kind == null ? "unadapted-temporal" : kind);
        } else {
            writeValue(out, value.value(), path);
        }
    }

    private static void writeObject(DataOutputStream out, Map<?, ?> value, String path, List<Field> prepared)
            throws IOException {
        List<Field> ordered = prepared;
        if (ordered == null || ordered.size() != value.size() || ordered.stream().anyMatch(field -> !value.containsKey(field.name))) {
            ordered = new ArrayList<>(value.size());
            for (Object key : value.keySet()) {
                String name = RowMapKeys.requireString(key, path);
                ordered.add(new Field(name));
            }
            ordered.sort((left, right) -> Arrays.compareUnsigned(left.utf8, right.utf8));
        }
        out.writeByte(0x0e);
        out.writeInt(ordered.size());
        for (Field field : ordered) {
            writeBytes(out, field.utf8);
            writeValue(out, value.get(field.name), RowMapKeys.childPath(path, field.name));
        }
    }

    private static void writeArray(DataOutputStream out, List<?> values, String path) throws IOException {
        out.writeByte(0x0f);
        out.writeInt(values.size());
        for (int index = 0; index < values.size(); index++) {
            writeValue(out, values.get(index), path + "/" + index);
        }
    }

    private static void writeInteger(DataOutputStream out, BigInteger value) throws IOException {
        out.writeByte(0x02);
        writeBytes(out, value.toByteArray());
    }

    private static void writeBinary(DataOutputStream out, byte subtype, byte[] bytes) throws IOException {
        out.writeByte(0x07);
        out.writeByte(subtype);
        writeBytes(out, bytes);
    }

    private static void writeInstant(DataOutputStream out, Instant value) throws IOException {
        out.writeByte(0x0b);
        out.writeLong(value.getEpochSecond());
        out.writeInt(value.getNano());
    }

    private static void writeBytes(DataOutputStream out, byte[] value) throws IOException {
        out.writeInt(value.length);
        out.write(value);
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is unavailable", impossible);
        }
    }
}
