package io.tapstate.runtime.engine.join;

import io.tapstate.core.event.ConvertedValue;
import io.tapstate.spi.store.KeyedStateStore;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What the bridge under a join map has to do, and the two ways it can look right while doing nothing.
 *
 * <ul>
 *   <li><b>It can answer a batch one key at a time.</b> Every value comes back, so nothing about the
 *       result differs; a large recompute takes three orders of magnitude longer and the run reports
 *       only its own slowness. Witnessed by counting what the layer beneath was asked, not by timing.
 *   <li><b>It can count a batch as one reach.</b> The pressure ratio is a share of reaching that went
 *       to storage, and reaching is per key - counting a thousand-key batch as one loosens the ratio by
 *       the batch size, and the alarm goes on reporting a healthy namespace for ever.
 * </ul>
 */
class JoinStateMapStoreTest {

    @Test void malformedTypedColdValuesFailWithoutExposingTheirContents() {
        var invalid = List.of(
                "{\"type\":\"array\",\"component\":\"java.lang.Runtime\",\"value\":[]}",
                "{\"type\":\"array\",\"component\":\"java.lang.String\",\"value\":[true]}",
                "{\"type\":\"array\",\"component\":\"int[]\",\"value\":[\"private-value\"]}",
                "{\"type\":\"array\",\"component\":\"int[wrong]\",\"value\":[]}",
                "{\"type\":\"utf16\",\"value\":{\"$binary\":{\"base64\":\"AA==\",\"subType\":\"00\"}}}",
                "{\"type\":\"utf16\",\"value\":{\"$binary\":{\"base64\":\"AAA=\",\"subType\":\"01\"}}}",
                "{\"type\":\"set\",\"value\":[true,true]}",
                "{\"type\":\"localDate\",\"value\":\"private-invalid-date\"}",
                "{\"type\":\"unrecognized\",\"value\":\"private-value\"}");
        for (String value : invalid) {
            String payload = "{\"fields\":[[\"value\"," + value + "]]}";
            assertThatThrownBy(() -> JoinStateEncoding.decodeRow(payload.getBytes(java.nio.charset.StandardCharsets.UTF_8)))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(io.tapstate.spi.store.IoError.DOCUMENT_UNREADABLE);
                        assertThat(failure.getCause()).isNull();
                        assertThat(failure.args().toString()).doesNotContain("private-invalid-date", "private-value");
                    });
        }
    }

    @Test void physicalValuesCannotAlsoDeclareAPdkTime() {
        var time = java.time.Instant.EPOCH;
        var date = java.time.LocalDate.EPOCH;
        var local = java.time.LocalTime.NOON;
        var carriers = List.of(
                new ConvertedValue(25L, null, "Int8", null, null),
                new ConvertedValue(25L, null, "Int16", null, null),
                new ConvertedValue(25L, null, "Int32", null, null),
                new ConvertedValue(25L, null, "BigInteger", null, null),
                new ConvertedValue(java.math.BigInteger.TWO.pow(64), null, "WideInteger", null, null),
                new ConvertedValue(0.5d, null, "Float32", null, null),
                new ConvertedValue(time, null, "ZonedDateTime", "UTC", null),
                new ConvertedValue(time, null, "RawZonedDateTime", "UTC", null),
                new ConvertedValue(time, null, "OffsetDateTime", "Z", null),
                new ConvertedValue(time, null, "RawOffsetDateTime", "Z", null),
                new ConvertedValue(date.atTime(local), null, "LocalDateTime", null, null),
                new ConvertedValue(date, null, "LocalDate", null, null),
                new ConvertedValue(local, null, "LocalTime", null, null),
                new ConvertedValue(local.atOffset(java.time.ZoneOffset.UTC), null, "OffsetTime", null, null));
        var row = Map.<String, Object>of("items", carriers,
                "other", new ConvertedValue(time, null, "FutureKind", "opaque", "opaque"));
        assertThat(JoinStateEncoding.decodeRow(JoinStateEncoding.encodeRow(row))).isEqualTo(row);
        for (var carrier : carriers) {
            var conflict = new ConvertedValue(carrier.value(), null, carrier.valueKind(),
                    carrier.typeDescription(), "private-time");
            var bytes = JoinStateEncoding.encodeRow(Map.of("items", List.of(conflict)));
            assertThatThrownBy(() -> JoinStateEncoding.decodeRow(bytes)).as(carrier.valueKind())
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(io.tapstate.spi.store.IoError.DOCUMENT_UNREADABLE);
                        assertThat(failure.args()).containsOnly(Map.entry("id", "join-result"), Map.entry("field", "join-state"));
                        assertThat(failure.getCause()).isNull();
                    });
        }
    }

    @Test void retainedClocksRequireTheirDeclaredTypeAndDescriptor() {
        var time = java.time.Instant.EPOCH;
        var local = java.time.LocalTime.NOON;
        var broken = List.of(
                new ConvertedValue("private-value", null, "LocalDateTime", null, null),
                new ConvertedValue(time, null, "LocalDate", null, null),
                new ConvertedValue(time, null, "LocalTime", null, null),
                new ConvertedValue(local, null, "OffsetTime", null, null),
                new ConvertedValue(time, null, "OffsetDateTime", "Asia/Kathmandu", null),
                new ConvertedValue(time, null, "RawOffsetDateTime", null, null),
                new ConvertedValue(time, null, "RawZonedDateTime", "private-zone", null),
                new ConvertedValue(time, null, "ZonedDateTime", "[]", null),
                new ConvertedValue(local, null, "LocalTime", "[12345678901234567890e+]", null),
                new ConvertedValue(local, null, "LocalTime", "[\"12:00\",\"private-value\"]", null),
                new ConvertedValue(local, null, "LocalTime", "[\"01:00\",\"{}\"]", null));
        for (var clock : broken) {
            var bytes = JoinStateEncoding.encodeRow(Map.of("items", List.of(clock)));
            assertThatThrownBy(() -> JoinStateEncoding.decodeRow(bytes))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(io.tapstate.spi.store.IoError.DOCUMENT_UNREADABLE);
                        assertThat(failure.args()).containsOnly(Map.entry("id", "join-result"), Map.entry("field", "join-state"));
                        assertThat(failure.getCause()).isNull();
                    });
        }
        var row = Map.<String, Object>of("items", List.of(
                new ConvertedValue(time, null, "ZonedDateTime", "[\"Asia/Kathmandu\",\"{}\"]", null),
                new ConvertedValue(time, null, "RawOffsetDateTime", "+05:45", null),
                new ConvertedValue(local, null, "LocalTime", "[\"12:00\",\"{}\"]", null),
                new ConvertedValue(local, null, "FutureClock", "opaque", null)));
        assertThat(JoinStateEncoding.decodeRow(JoinStateEncoding.encodeRow(row))).isEqualTo(row);
    }

    @Test void knownWidthsMustMatchTheirPayloadsButUnknownKindsRemainReadable() {
        var min = java.math.BigInteger.valueOf(Long.MIN_VALUE);
        var max = java.math.BigInteger.valueOf(Long.MAX_VALUE);
        for (var broken : List.of(new ConvertedValue(128L, null, "Int8", null, null),
                new ConvertedValue(-32769L, null, "Int16", null, null),
                new ConvertedValue(2147483648L, null, "Int32", null, null),
                new ConvertedValue(1.0d, null, "BigInteger", null, null),
                new ConvertedValue("private-value", null, "WideInteger", null, null),
                new ConvertedValue(min, null, "WideInteger", null, null),
                new ConvertedValue(max, null, "WideInteger", null, null),
                new ConvertedValue(0.1d, null, "Float32", null, null))) {
            var outer = new ConvertedValue(broken, null, "RawNumber", null, null);
            var bytes = JoinStateEncoding.encodeRow(Map.of("items", List.of(Map.of("value", outer))));
            assertThatThrownBy(() -> JoinStateEncoding.decodeRow(bytes))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(io.tapstate.spi.store.IoError.DOCUMENT_UNREADABLE);
                        assertThat(failure.args()).containsOnly(Map.entry("id", "join-result"), Map.entry("field", "join-state"));
                        assertThat(failure.getCause()).isNull();
                    });
        }
        var values = List.of(new ConvertedValue(2147483648L, null, "FutureNumber", "opaque", null),
                new ConvertedValue(min.subtract(java.math.BigInteger.ONE), null, "WideInteger", null, null),
                new ConvertedValue(max.add(java.math.BigInteger.ONE), null, "WideInteger", null, null),
                new ConvertedValue(7L, null, "ExactNumber", "{\"precision\":17}", null),
                new ConvertedValue(7L, null, "RawNumber", "{}", null),
                new ConvertedValue(2147483647L, null, "Int32", null, null),
                new ConvertedValue((double) 0.1f, null, "Float32", null, null));
        var row = Map.<String, Object>of("items", values);
        assertThat(JoinStateEncoding.decodeRow(JoinStateEncoding.encodeRow(row))).isEqualTo(row);
    }

    @Test void coldRowsPreserveSupportedScalarTypesAndExactTemporalValues() {
        var instant = java.time.Instant.parse("2026-12-16T01:02:03.123456789Z");
        var values = java.util.Arrays.asList(null, true, "plain", "paired \uD83D\uDE00", "unpaired \uD800",
                3, 4L, 1.25D, (short) 2, (byte) 1, 1.5F, '\uD800',
                new java.math.BigInteger("123456789012345678901"), new java.math.BigDecimal("1.2300"),
                instant, java.time.LocalDate.of(2026, 12, 16), java.time.LocalTime.of(1, 2, 3, 123),
                java.time.LocalDateTime.of(2026, 12, 16, 1, 2, 3, 123),
                java.time.OffsetTime.parse("01:02:03.000000123+08:00"),
                java.time.OffsetDateTime.parse("2026-12-16T01:02:03.000000123+08:00"),
                java.time.ZonedDateTime.parse("2026-12-16T01:02:03.000000123+08:00[Asia/Shanghai]"),
                java.time.Year.of(2026), new java.util.UUID(7, 11), new java.util.Date(123456789L),
                java.sql.Timestamp.from(instant), new java.sql.Date(123456789L), new java.sql.Time(123456789L));
        for (Object original : values) {
            var row = new java.util.LinkedHashMap<String, Object>();
            row.put("value", original);
            byte[] encoded = JoinStateEncoding.encodeRow(row);
            var restored = (Map<?, ?>) JoinStateEncoding.decodeRow(encoded);
            assertThat(restored.containsKey("value")).isTrue();
            Object actual = restored.get("value");
            assertThat(actual).isEqualTo(original);
            if (original != null) assertThat(actual.getClass()).isEqualTo(original.getClass());
        }
    }

    @Test void coldRowsRetainPrimitiveAndNullableWrapperArrayTypes() {
        for (Object original : java.util.List.of(new boolean[]{true, false}, new short[]{1, 2},
                new long[]{1, 2}, new char[]{'x', '\uD800'}, new float[]{1.5F}, new double[]{1.25D},
                new Boolean[]{true, null}, new Byte[]{1, null}, new Short[]{2, null},
                new Character[]{'x', null}, new Float[]{1.5F, null}, new Double[]{1.25D, null},
                new java.math.BigInteger[]{java.math.BigInteger.TEN, null},
                new java.time.LocalDate[]{java.time.LocalDate.of(2026, 12, 16), null},
                new Object[][]{{1, "x"}, {null, true}})) {
            var row = Map.<String, Object>of("value", original);
            byte[] encoded = JoinStateEncoding.encodeRow(row);
            var restored = (Map<?, ?>) JoinStateEncoding.decodeRow(encoded);
            Object actual = restored.get("value");
            assertThat(actual.getClass()).isEqualTo(original.getClass());
            assertThat(java.util.Objects.deepEquals(actual, original)).isTrue();
        }
    }

    @Test
    void versionedPayloadsKeepJoinTypesOrderAndWriterStamp() {
        var row = new LinkedHashMap<String, Object>();
        row.put("nullable", null);
        row.put("$numberInt", 7);
        row.put("a.b", 7L);
        row.put("amount", new java.math.BigDecimal("1234.500"));
        row.put("when", java.time.Instant.parse("2026-12-10T01:02:03.123456789Z"));
        row.put("nested", List.of(Map.of("type", new io.tapstate.core.event.ConvertedValue(
                new io.tapstate.core.event.Bytes((byte) 0x80, new byte[]{1, 2}), "binary", "bytes", "type", null))));
        row.put(JoinDriver.WRITTEN_IN, "writer:42");
        byte[] bytes = JoinStateEncoding.encode("facts", row);
        assertThat(new String(bytes, java.nio.charset.StandardCharsets.UTF_8)).contains("writer", "batch").doesNotContain("writtenIn");
        var restored = (Map<?, ?>) JoinStateEncoding.decode("facts", bytes);
        assertThat(restored).isEqualTo(row);
        assertThat(new ArrayList<>(restored.keySet())).isEqualTo(new ArrayList<>(row.keySet()));
        for (Object value : List.of(Map.of("id", 3L), new ReverseBucket(List.of("b", "a", "b"), 2), 42L))
            assertThat(JoinStateEncoding.decode("join", JoinStateEncoding.encode("join", value))).isEqualTo(value);
    }

    @Test
    void aBinaryResultHasStableIdentityBytesAcrossWriters() {
        var payload = new io.tapstate.core.event.Bytes((byte) 0x80, new byte[]{1, 2});
        var image = Map.<String, Object>of("payload", List.of(payload));
        String canonical = """
                {"fields":[["payload",[{"type":"bytes","value":{"$binary":{"base64":"AQI=","subType":"80"}}}]]]}""";
        String alternate = """
                {"fields":[["payload",[{"value":{"$binary":{"subType":"80","base64":"AQI="}},"type":"bytes"}]]]}""";
        assertThat(JoinStateEncoding.decodeRow(alternate.getBytes(java.nio.charset.StandardCharsets.UTF_8))).isEqualTo(image);
        assertThat(JoinStateEncoding.encodeRow(image)).isEqualTo(canonical.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    @Test
    void nestedMapsRemainReadableAtTheEventDepthLimit() {
        Map<String, Object> row = Map.of("id", 7L);
        for (int i = 0; i < 127; i++) row = Map.of("level", row);
        io.tapstate.core.event.EventJsonValues.normalize(row);
        assertThat(JoinStateEncoding.decode("facts", JoinStateEncoding.encode("facts", row))).isEqualTo(row);
    }

    @Test
    void typedCollectionsDoNotBecomeListsDuringAColdRead() {
        for (Object original : List.of(new int[]{1, 2}, new String[]{"a", null}, java.util.Set.of("a", "b"),
                new int[][]{{1}, {2}}, new byte[][]{{1, 2}}, new java.time.Instant[]{java.time.Instant.EPOCH},
                new io.tapstate.core.event.Bytes[]{new io.tapstate.core.event.Bytes((byte) 0, new byte[]{3})},
                new Map<?, ?>[]{Map.of("id", 1)})) {
            var encoded = JoinStateEncoding.encode("dimension", Map.of("values", original));
            var row = (Map<?, ?>) JoinStateEncoding.decode("dimension", encoded);
            assertThat(row.get("values")).isEqualTo(original);
        }
    }

    @Test
    void corruptJoinPayloadsFailWithoutReturningPartialRows() {
        for (String bad : List.of("{}", "{\"fields\":[[\"id\",null],[\"id\",true]]}",
                "{\"fields\":[],\"writer\":\"orphan\"}", "{\"factKeys\":[]}", "{\"batch\":{\"$numberInt\":\"1\"}}")) {
            assertThatThrownBy(() -> JoinStateEncoding.decode("join", bad.getBytes(java.nio.charset.StandardCharsets.UTF_8)))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, failure ->
                            assertThat(failure.code()).isEqualTo(io.tapstate.spi.store.IoError.DOCUMENT_UNREADABLE));
        }
    }

    @Test
    void aBatchIsAskedOfTheLayerBeneathAsOneBatch() {
        RecordingStore store = new RecordingStore();
        store.put("ns", "kO1", "state of O1");
        store.put("ns", "kO2", "state of O2");
        JoinStateMapStore bridge = bridge("ns", store, new JoinStateStats());

        Map<Object, Object> loaded = bridge.loadAll(List.of("O1", "O2"));

        assertThat(loaded).containsEntry("O1", "state of O1").containsEntry("O2", "state of O2");
        assertThat(store.batches).hasSize(1);
        assertThat(store.singles).as("nothing fell back to the key-at-a-time read").isEmpty();
    }

    @Test
    void aKeyWithNoStateIsLeftOutOfTheAnswer() {
        RecordingStore store = new RecordingStore();
        store.put("ns", "kO1", "state of O1");
        JoinStateMapStore bridge = bridge("ns", store, new JoinStateStats());

        assertThat(bridge.loadAll(List.of("O1", "never-saved"))).containsOnlyKeys("O1");
    }

    /**
     * What comes back from the layer beneath is filed under rendered names; what the map wants back is
     * its own key objects. A bridge that answered under the names would hand the map keys it does not
     * have, and the map would treat every one of them as a miss it had just filled.
     */
    @Test
    void theAnswerComesBackUnderTheMapsOwnKeysNotTheRenderedNames() {
        RecordingStore store = new RecordingStore();
        ReverseBucket.At page = new ReverseBucket.At("C1", 2);
        store.put("ns", JoinStateKeys.nameOf(page), "the page");
        JoinStateMapStore bridge = bridge("ns", store, new JoinStateStats());

        assertThat(bridge.loadAll(List.of(page))).containsEntry(page, "the page");
    }

    @Test
    void theKeysOfANamespaceAreNeverListed() {
        JoinStateMapStore bridge = bridge("ns", new RecordingStore(), new JoinStateStats());

        assertThat(bridge.loadAllKeys()).isNotNull().isEmpty();
    }

    @Test
    void whatWasWrittenComesBackAsItWasWritten() {
        RecordingStore store = new RecordingStore();
        JoinStateMapStore bridge = bridge("ns", store, new JoinStateStats());

        bridge.store("O1", new ReverseBucket(List.of("a", "b"), 3));

        assertThat(bridge.load("O1")).isEqualTo(new ReverseBucket(List.of("a", "b"), 3));
    }

    /**
     * The item the batch read exists for, stated as a number. Keys and trips are separate counters, and
     * the pressure ratio is computed on keys - so a batch of five that went to storage is five reaches
     * served from storage, in one trip.
     */
    @Test
    void aBatchCountsItsKeysAsReachesAndItselfAsOneTrip() {
        RecordingStore store = new RecordingStore();
        JoinStateStats stats = new JoinStateStats();
        JoinStateMapStore bridge = bridge("ns", store, stats);

        bridge.loadAll(List.of("O1", "O2", "O3", "O4", "O5"));

        assertThat(stats.keysFromCold("ns")).isEqualTo(5);
        assertThat(stats.trips("ns")).isEqualTo(1);
    }

    @Test
    void aSingleReadIsOneKeyAndOneTrip() {
        RecordingStore store = new RecordingStore();
        JoinStateStats stats = new JoinStateStats();
        JoinStateMapStore bridge = bridge("ns", store, stats);

        bridge.load("O1");

        assertThat(stats.keysFromCold("ns")).isEqualTo(1);
        assertThat(stats.trips("ns")).isEqualTo(1);
    }

    /**
     * A mirror key and an index page key share one namespace's worth of names in the layer beneath, and
     * a mirror key is a rendering that can hold anything - including something shaped like a page name.
     * Two keys sharing a name is one reading and overwriting the other's state, with the right shape.
     */
    @Test
    void aMirrorKeyCannotBeReadAsAnIndexPageOrTheOtherWayAround() {
        String looksLikeAPage = "0/C1";

        assertThat(JoinStateKeys.nameOf(looksLikeAPage))
                .isNotEqualTo(JoinStateKeys.nameOf(new ReverseBucket.At("C1", 0)));
        assertThat(JoinStateKeys.nameOf(new ReverseBucket.At("C1", 10)))
                .isNotEqualTo(JoinStateKeys.nameOf(new ReverseBucket.At("C1", 1)));
        assertThat(JoinStateKeys.nameOf(new ReverseBucket.At("1/C1", 0)))
                .as("the first slash separates, so a key holding one still cannot be read across")
                .isNotEqualTo(JoinStateKeys.nameOf(new ReverseBucket.At("C1", 1)));
    }

    @Test
    void aKeyOfAKindThisLayerCannotNameCrashesRatherThanBeingGivenOne() {
        assertThatThrownBy(() -> JoinStateKeys.nameOf(42))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("no name in the state layer");
    }

    private static JoinStateMapStore bridge(String namespace, KeyedStateStore store,
            JoinStateStats stats) {
        return new JoinStateMapStore(namespace, store, stats);
    }

    /** A cold layer that says what it was asked, and how. */
    private static final class RecordingStore implements KeyedStateStore {

        private final Map<String, byte[]> entries = new HashMap<>();
        private final List<String> singles = new ArrayList<>();
        private final List<Collection<String>> batches = new ArrayList<>();

        void put(String namespace, String key, Object state) {
            entries.put(namespace + " " + key, JoinStateMapStoreTest.bytes(state));
        }

        @Override
        public Optional<byte[]> load(String namespace, String key) {
            singles.add(key);
            return Optional.ofNullable(entries.get(namespace + " " + key));
        }

        @Override
        public Map<String, byte[]> loadAll(String namespace, Collection<String> keys) {
            batches.add(List.copyOf(keys));
            Map<String, byte[]> loaded = new LinkedHashMap<>();
            for (String key : keys) {
                byte[] state = entries.get(namespace + " " + key);
                if (state != null) {
                    loaded.put(key, state);
                }
            }
            return loaded;
        }

        @Override
        public void save(String namespace, String key, byte[] state) {
            entries.put(namespace + " " + key, state);
        }

        @Override
        public Optional<byte[]> saveIfAbsent(String namespace, String key, byte[] state) {
            return Optional.ofNullable(entries.putIfAbsent(namespace + " " + key, state));
        }

        @Override
        public void delete(String namespace, String key) {
            entries.remove(namespace + " " + key);
        }

        @Override
        public void dropNamespace(String namespace) {
            entries.keySet().removeIf(id -> id.startsWith(namespace + " "));
        }

        @Override
        public long count(String namespace) {
            return entries.keySet().stream().filter(id -> id.startsWith(namespace + " ")).count();
        }
    }

    private static byte[] bytes(Object state) {
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        try (java.io.ObjectOutputStream stream = new java.io.ObjectOutputStream(out)) {
            stream.writeObject(state);
        } catch (java.io.IOException cause) {
            throw new IllegalStateException(cause);
        }
        return out.toByteArray();
    }
}
