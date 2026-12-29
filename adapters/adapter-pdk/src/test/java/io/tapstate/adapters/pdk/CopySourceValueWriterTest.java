package io.tapstate.adapters.pdk;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.type.TapArray;
import io.tapdata.entity.schema.type.TapMap;
import io.tapdata.entity.schema.type.TapRaw;
import io.tapdata.entity.schema.type.TapType;
import io.tapdata.entity.schema.value.TapArrayValue;
import io.tapdata.entity.schema.value.TapMapValue;
import io.tapdata.entity.schema.value.TapNumberValue;
import io.tapdata.entity.schema.value.TapRawValue;
import io.tapdata.entity.schema.value.TapValue;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.RowValueError;
import io.tapstate.spi.sink.DdlPolicy;
import io.tapstate.spi.sink.WriteMode;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.OffsetTime;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class CopySourceValueWriterTest {
    private final List<TapRecordEvent> writes = new ArrayList<>();

    private PdkSinkWriter writer(Path directory) {
        return writer(directory, codecs -> {});
    }

    private PdkSinkWriter writer(Path directory, java.util.function.Consumer<TapCodecsRegistry> configure) {
        var ref = new ConnectorRef(List.of(Synthetic.countingSink(directory)), "synthetic.CountingSink", "2.0.8", null);
        var connector = PdkConnector.open("demo", ref, Map.of());
        configure.accept(connector.codecs());
        return new PdkSinkWriter(connector, (context, events, table, callback) -> {
            writes.addAll(events);
            callback.accept(new WriteListResult<>((long) events.size(), 0L, 0L));
        }, WriteMode.UPSERT, DdlPolicy.FAIL, Map.of());
    }

    @Test
    void validateWideInputsBeforeARegisteredCodecCanRoundThem(@TempDir Path directory) throws Exception {
        var seen = new ArrayList<BigInteger>();
        var source = new TapCodecsRegistry().registerToTapValue(BigInteger.class, (value, type) -> {
            var integer = (BigInteger) value;
            seen.add(integer);
            return new TapNumberValue(integer.doubleValue());
        });
        var invalid = BigInteger.TEN.pow(34).add(BigInteger.ONE);
        try (var writer = writer(directory)) {
            for (var value : List.of(invalid, List.of(invalid.negate()))) {
                for (boolean snapshot : List.of(true, false)) {
                    var input = TapInsertRecordEvent.create().table("orders").after(Map.of("n", value));
                    assertThatThrownBy(() -> {
                        var event = snapshot ? TapEventCodec.decodeSnapshotRow(input, source, Map.of())
                                : TapEventCodec.decodeChange(input, source, Map.of());
                        writer.write(List.of(event)).toCompletableFuture().get(5, TimeUnit.SECONDS);
                    }).isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(RowValueError.INTEGER_NOT_EXACT);
                        assertThat(failure.args()).containsExactly(Map.entry("targetType", "Decimal128"));
                        assertThat(failure.getMessage()).doesNotContain(invalid.toString());
                    });
                }
            }
            assertThat(seen).isEmpty();
            assertThat(writes).isEmpty();
            var exact = BigInteger.TEN.pow(19);
            var input = TapInsertRecordEvent.create().table("orders").after(Map.of("n", exact));
            writer.write(List.of(TapEventCodec.decodeChange(input, source, Map.of())))
                    .toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertThat(seen).containsExactly(exact);
            assertThat(((TapInsertRecordEvent) writes.getFirst()).getAfter().get("n"))
                    .isInstanceOfSatisfying(BigDecimal.class, value ->
                            assertThat(value).isEqualByComparingTo(new BigDecimal(exact)));
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void sharedNumericResultRetainsEachSourceOccurrence(boolean reverse, @TempDir Path directory) throws Exception {
        long low = 9007199254740992L;
        var shared = new TapNumberValue((double) low);
        var calls = new ArrayList<Object>();
        var source = new TapCodecsRegistry().registerToTapValue(Long.class, (raw, field) -> {
            calls.add(raw);
            return shared;
        });
        var row = new java.util.LinkedHashMap<String, Object>();
        long first = reverse ? low + 1 : low;
        long second = reverse ? low : low + 1;
        row.put("first", first);
        row.put("second", second);
        row.put("nested", List.of(second, first));
        try (var writer = writer(directory)) {
            for (boolean snapshot : List.of(true, false)) {
                calls.clear();
                var input = TapInsertRecordEvent.create().table("orders").after(row);
                var event = snapshot ? TapEventCodec.decodeSnapshotRow(input, source, Map.of())
                        : TapEventCodec.decodeChange(input, source, Map.of());
                writer.write(List.of(event)).toCompletableFuture().get(5, TimeUnit.SECONDS);
                assertThat(((TapInsertRecordEvent) writes.getLast()).getAfter()).isEqualTo(row);
                assertThat(calls).containsExactly(first, second, second, first);
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void traversingABoxedPayloadDoesNotClaimItsArrayCodec(boolean first, @TempDir Path directory) throws Exception {
        var calls = new ArrayList<Object>();
        var source = new TapCodecsRegistry().registerToTapValue(DriverNumber[].class, (raw, field) -> {
            calls.add(raw);
            return TapNumberValue.ofNumber(42L);
        });
        var array = new DriverNumber[0];
        var values = new java.util.LinkedHashMap<String, Object>();
        if (first) values.put("boxed", new TapRawValue(array));
        values.put("direct", array);
        if (!first) values.put("boxed", new TapRawValue(array));
        try (var writer = writer(directory)) {
            for (boolean snapshot : List.of(true, false)) {
                calls.clear();
                var input = TapInsertRecordEvent.create().table("orders").after(values);
                var event = snapshot ? TapEventCodec.decodeSnapshotRow(input, source, Map.of())
                        : TapEventCodec.decodeChange(input, source, Map.of());
                writer.write(List.of(event)).toCompletableFuture().get(5, TimeUnit.SECONDS);
                var result = ((TapInsertRecordEvent) writes.getLast()).getAfter();
                assertThat(result).containsEntry("direct", 42L);
                assertThat((Object[]) result.get("boxed")).isEmpty();
                assertThat(calls).containsExactly((Object) array);
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
            "true,true,list", "true,false,list", "false,true,list", "false,false,list",
            "true,true,nested", "true,false,nested", "false,true,nested", "false,false,nested",
            "true,true,map", "true,false,map", "false,true,map", "false,false,map",
            "true,true,array", "true,false,array", "false,true,array", "false,false,array",
            "true,true,wrapped", "true,false,wrapped", "false,true,wrapped", "false,false,wrapped"})
    void convertedChildrenFollowTheEffectivePayload(boolean first, boolean invalid, String kind,
            @TempDir Path directory) throws Exception {
        try (var writer = writer(directory)) {
            for (boolean snapshot : List.of(true, false)) {
                var number = invalid ? BigInteger.TEN.pow(34).add(BigInteger.ONE) : BigInteger.TEN.pow(38);
                var list = new ArrayList<Object>();
                list.add(new DriverNumber(1L));
                var map = new java.util.LinkedHashMap<String, Object>(Map.of("a", list.getFirst()));
                var array = new Object[]{list.getFirst(), null};
                boolean wrapped = kind.equals("wrapped");
                var box = new TapRawValue(switch (kind) {
                    case "nested" -> List.of(list);
                    case "map" -> List.of(map);
                    case "array" -> List.of((Object) array);
                    default -> list;
                });
                var parent = new DriverMap();
                if (wrapped) parent.put("child", box);
                var values = new java.util.LinkedHashMap<String, Object>();
                if (first) values.put("shared", box);
                values.put("parent", parent);
                if (!first) values.put("shared", box);
                var calls = new ArrayList<Object>();
                var source = new TapCodecsRegistry().registerToTapValue(DriverMap.class, (raw, field) -> {
                    switch (kind) {
                        case "map" -> map.put("b", new DriverNumber(number));
                        case "array" -> array[1] = new DriverNumber(number);
                        default -> list.add(new DriverNumber(number));
                    }
                    return wrapped ? new TapMapValue((DriverMap) raw) : new TapRawValue(box.getValue());
                }).registerToTapValue(DriverNumber.class, (raw, field) -> {
                    var n = ((DriverNumber) raw).value();
                    calls.add(n);
                    return TapNumberValue.ofNumber(n);
                });
                var input = TapInsertRecordEvent.create().table("orders").after(values);
                java.util.function.Supplier<Envelope> read = () -> snapshot
                        ? TapEventCodec.decodeSnapshotRow(input, source, Map.of())
                        : TapEventCodec.decodeChange(input, source, Map.of());
                if (invalid) {
                    assertThatThrownBy(read::get).isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(RowValueError.INTEGER_NOT_EXACT);
                        assertThat(failure.args()).containsOnly(Map.entry("targetType", "Decimal128"));
                    });
                } else {
                    writer.write(List.of(read.get())).toCompletableFuture().get(5, TimeUnit.SECONDS);
                    var numbers = List.of(1L, new BigDecimal(number));
                    Object expected = switch (kind) {
                        case "nested" -> List.of(numbers);
                        case "map" -> List.of(Map.of("a", 1L, "b", new BigDecimal(number)));
                        case "array" -> List.of((Object) numbers.toArray());
                        default -> numbers;
                    };
                    var after = ((TapInsertRecordEvent) writes.getLast()).getAfter();
                    assertThat(after.get("shared")).usingRecursiveComparison().isEqualTo(expected);
                    assertThat(after.get("parent")).usingRecursiveComparison().isEqualTo(wrapped ? Map.of("child", expected) : expected);
                }
                assertThat(calls).containsExactly(1L, number);
                switch (kind) {
                    case "map" -> assertThat(map).containsOnly(Map.entry("a", new DriverNumber(1L)), Map.entry("b", new DriverNumber(number)));
                    case "array" -> assertThat(array).containsExactly(new DriverNumber(1L), new DriverNumber(number));
                    default -> assertThat(list).containsExactly(new DriverNumber(1L), new DriverNumber(number));
                }
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"false,plain", "true,plain", "false,nested", "true,nested",
            "false,converted", "true,converted"})
    void registeredMembersOfAnOriginFallbackAreConvertedOnce(boolean invalid, String wrapper,
            @TempDir Path directory) throws Exception {
        var calls = new ArrayList<Object>();
        var source = new TapCodecsRegistry().registerToTapValue(DriverNumber.class, (raw, field) -> {
            calls.add(raw);
            return TapNumberValue.ofNumber(((DriverNumber) raw).value());
        });
        var number = invalid ? BigInteger.TEN.pow(34).add(BigInteger.ONE) : BigInteger.TEN.pow(38);
        var member = new DriverNumber(number);
        var box = new TapRawValue();
        box.setOriginValue(List.of(member));
        source.registerToTapValue(DriverGroup.class, (raw, field) -> new TapRawValue(box));
        Object value = switch (wrapper) {
            case "converted" -> new DriverGroup(number);
            case "nested" -> new TapRawValue(box);
            default -> box;
        };
        try (var writer = writer(directory)) {
            for (boolean snapshot : List.of(true, false)) {
                calls.clear();
                var input = TapInsertRecordEvent.create().table("orders").after(Map.of("data", value));
                java.util.function.Supplier<Envelope> read = () -> snapshot
                        ? TapEventCodec.decodeSnapshotRow(input, source, Map.of())
                        : TapEventCodec.decodeChange(input, source, Map.of());
                if (invalid) {
                    assertThatThrownBy(read::get).isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(RowValueError.INTEGER_NOT_EXACT);
                        assertThat(failure.args()).containsOnly(Map.entry("targetType", "Decimal128"));
                    });
                } else {
                    writer.write(List.of(read.get())).toCompletableFuture().get(5, TimeUnit.SECONDS);
                    assertThat(((TapInsertRecordEvent) writes.getLast()).getAfter())
                            .containsEntry("data", List.of(new BigDecimal(number)));
                }
                assertThat(calls).containsExactly(member);
                assertThat(box.getValue()).isNull();
                assertThat(box.getOriginValue()).isEqualTo(List.of(member));
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"map,false", "map,true", "list,false", "list,true", "array,false", "array,true",
            "rename,false", "rename,true"})
    @SuppressWarnings("unchecked")
    void updatesToTheSourceOrItsConvertedPayloadAreDelivered(String kind, boolean editCopy,
            @TempDir Path directory) throws Exception {
        try (var writer = writer(directory)) {
            for (boolean snapshot : List.of(true, false)) {
                var a = new DriverNumber(1L);
                var b = new DriverNumber(2L);
                Object payload = switch (kind) {
                    case "map", "rename" -> new java.util.LinkedHashMap<>(Map.of("a", a));
                    case "array" -> new Object[] {a, null};
                    default -> new ArrayList<>(List.of(a));
                };
                var parent = new DriverMap();
                parent.put("child", new TapRawValue(payload));
                var calls = new ArrayList<Object>();
                var source = new TapCodecsRegistry().registerToTapValue(DriverMap.class, (raw, field) -> {
                    var copy = ((TapRawValue) ((DriverMap) raw).get("child")).getValue();
                    var toChange = editCopy ? copy : payload;
                    switch (kind) {
                        case "map" -> ((Map<String, Object>) toChange).put("b", b);
                        case "rename" -> {
                            var map = (Map<String, Object>) toChange;
                            map.put("b", map.remove("a"));
                        }
                        case "array" -> ((Object[]) toChange)[1] = b;
                        default -> ((List<Object>) toChange).add(b);
                    }
                    return new TapRawValue(toChange);
                }).registerToTapValue(DriverNumber.class, (raw, field) -> {
                    calls.add(raw);
                    return TapNumberValue.ofNumber(((DriverNumber) raw).value());
                });
                var input = TapInsertRecordEvent.create().table("orders").after(Map.of("v", parent));
                var event = snapshot ? TapEventCodec.decodeSnapshotRow(input, source, Map.of())
                        : TapEventCodec.decodeChange(input, source, Map.of());
                writer.write(List.of(event)).toCompletableFuture().get(5, TimeUnit.SECONDS);
                Object output = ((TapInsertRecordEvent) writes.getLast()).getAfter().get("v");
                if (kind.equals("rename")) {
                    assertThat(output).isEqualTo(Map.of("b", 1L));
                    assertThat(calls).containsExactly(a);
                    continue;
                }
                if (kind.equals("array")) assertThat((Object[]) output).containsExactly(1L, 2L);
                else assertThat(output).isEqualTo(kind.equals("map") ? Map.of("a", 1L, "b", 2L) : List.of(1L, 2L));
                assertThat(calls).containsExactly(a, b);
                assertThat(((TapRawValue) parent.get("child")).getValue()).isSameAs(payload);
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
            "true,true,false", "true,false,false", "false,true,false", "false,false,false",
            "true,true,true", "true,false,true", "false,true,true", "false,false,true"})
    void aCodecCanReturnAMutableOrPreexistingNumericBox(boolean first, boolean mutable, boolean custom,
            @TempDir Path directory) throws Exception {
        var standard = new TapNumberValue(9007199254740992d);
        var driver = new DriverBox(new io.tapdata.entity.schema.type.TapNumber(), 9007199254740992d);
        TapValue<?, ?> box = custom ? driver : standard;
        var source = new TapCodecsRegistry().registerToTapValue(Long.class, (raw, field) -> {
            if (mutable) {
                if (custom) driver.setValue(raw);
                else standard.setNumberValue((Long) raw);
            }
            return box;
        });
        try (var writer = writer(directory)) {
            for (boolean snapshot : List.of(true, false)) {
                var values = new java.util.LinkedHashMap<String, Object>();
                long n = mutable ? 1L : 9007199254740993L;
                if (first) values.put("n", n);
                values.put("other", mutable ? 2L : box);
                if (!first) values.put("n", n);
                var input = TapInsertRecordEvent.create().table("orders").after(values);
                var event = snapshot ? TapEventCodec.decodeSnapshotRow(input, source, Map.of())
                        : TapEventCodec.decodeChange(input, source, Map.of());
                writer.write(List.of(event)).toCompletableFuture().get(5, TimeUnit.SECONDS);
                Object other = mutable ? (Object) 2L : 9007199254740992d;
                assertThat(((TapInsertRecordEvent) writes.getLast()).getAfter())
                        .containsOnly(Map.entry("n", n), Map.entry("other", other));
            }
        }
    }

    @Test
    void aDirectDoubleViewCannotRoundTheOriginalNumber(@TempDir Path directory) throws Exception {
        var source = new TapCodecsRegistry();
        for (var kind : List.of(BigInteger.class, BigDecimal.class, Long.class, Short.class, Float.class)) {
            source.registerToTapValue(kind, (value, type) -> new TapNumberValue(((Number) value).doubleValue()));
        }
        source.registerToTapValue(Integer.class, (value, type) -> new TapNumberValue(((Number) value).doubleValue() * 2));
        var wide = BigInteger.TEN.pow(19).add(BigInteger.ONE);
        var exact = List.<Number>of(9007199254740993L, new BigDecimal("0.1000000000000000001"), BigInteger.ONE,
                (short) 25, 0.1f);
        var row = Map.<String, Object>of("n", wide, "items", exact, "changed", 3);
        try (var writer = writer(directory)) {
            for (boolean snapshot : List.of(true, false)) {
                var input = TapInsertRecordEvent.create().table("orders").after(row);
                var event = snapshot ? TapEventCodec.decodeSnapshotRow(input, source, Map.of())
                        : TapEventCodec.decodeChange(input, source, Map.of());
                writer.write(List.of(event)).toCompletableFuture().get(5, TimeUnit.SECONDS);
                assertThat(((TapInsertRecordEvent) writes.getLast()).getAfter())
                        .containsOnly(Map.entry("n", new BigDecimal(wide)), Map.entry("items", exact),
                                Map.entry("changed", 6d));
            }
        }
    }

    @Test
    void reverseArrayCodecStillConvertsTheChildren(@TempDir Path directory) throws Exception {
        var time = java.time.LocalTime.of(1, 2, 3, 123456789);
        var input = TapInsertRecordEvent.create().table("orders").after(Map.of("times", List.of(time)));
        var calls = new ArrayList<String>();
        try (var writer = writer(directory, codecs -> {
            codecs.registerFromTapValue(TapArrayValue.class, array -> {
                calls.add("array");
                return array.getValue().toArray();
            });
            codecs.registerFromTapValue(TapRawValue.class, raw -> {
                calls.add("clock");
                return raw.getValue();
            });
        })) {
            writer.write(List.of(TapEventCodec.decodeChange(input, new TapCodecsRegistry(), Map.of())))
                    .toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
        var output = ((TapInsertRecordEvent) writes.getFirst()).getAfter();
        assertThat((Object[]) output.get("times")).containsExactly(time);
        assertThat(calls).containsExactlyInAnyOrder("array", "clock");
    }

    @Test
    void writesExactSourceValuesThroughTheConnectorCallback(@TempDir Path directory) throws Exception {
        var zone = ZonedDateTime.parse("2026-11-01T01:30:12.123456789-05:00[America/New_York]");
        var local = LocalDateTime.parse("2026-11-01T01:30:12.123456789");
        var values = List.of((byte) -128, (short) 32767, 25, 25L, BigInteger.valueOf(25), 0.1f, -0.0f,
                Float.MIN_VALUE, Double.MAX_VALUE, new BigDecimal("0.1200"), zone, zone.toOffsetDateTime(),
                local, local.toLocalDate(), local.toLocalTime(), OffsetTime.parse("07:45:12.123456789+05:45"));
        var wide = BigInteger.TEN.pow(38);
        var source = Map.<String, Object>of("values", values, "zone", zone, "nested", Map.of("n", wide));
        var expected = Map.<String, Object>of("values", values, "zone", zone, "nested", Map.of("n", new BigDecimal(wide)));
        var insert = TapInsertRecordEvent.create().table("orders").after(source);
        var update = TapUpdateRecordEvent.create().table("orders").before(source).after(Map.of("qty", (byte) 1));
        var codecs = new TapCodecsRegistry();
        try (var writer = writer(directory)) {
            writer.write(List.of(TapEventCodec.decodeSnapshotRow(insert, codecs, Map.of()),
                    TapEventCodec.decodeChange(insert, codecs, Map.of()), TapEventCodec.decodeChange(update, codecs, Map.of())))
                    .toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
        assertThat(writes).hasSize(3);
        assertThat(((TapInsertRecordEvent) writes.get(0)).getAfter()).isEqualTo(expected);
        assertThat(((TapInsertRecordEvent) writes.get(1)).getAfter()).isEqualTo(expected);
        assertThat(((TapUpdateRecordEvent) writes.get(2)).getBefore()).isEqualTo(expected);
        assertThat(((TapUpdateRecordEvent) writes.get(2)).getAfter()).containsEntry("qty", (byte) 1);
    }

    @Test
    void explicitRawValuesKeepTheirTypesAndCannotBypassExactnessChecks(@TempDir Path directory) throws Exception {
        var zone = ZonedDateTime.parse("2026-11-01T01:30:12.123456789-04:00[America/New_York]");
        var values = List.of((byte) 1, (short) 1, 1, 1L, 1.25f, BigInteger.ONE, zone, zone.toOffsetDateTime(),
                zone.toLocalDateTime(), zone.toLocalDate(), zone.toLocalTime(), zone.toOffsetDateTime().toOffsetTime());
        var boxed = values.stream().map(TapRawValue::new).toList();
        var input = TapInsertRecordEvent.create().table("orders").after(Map.of("nested", boxed,
                "wide", new TapRawValue(BigInteger.TEN.pow(38))));
        var codecs = new TapCodecsRegistry();
        try (var writer = writer(directory)) {
            writer.write(List.of(TapEventCodec.decodeChange(input, codecs, Map.of())))
                    .toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
        assertThat(((TapInsertRecordEvent) writes.getFirst()).getAfter())
                .containsEntry("nested", values).containsEntry("wide", new BigDecimal(BigInteger.TEN.pow(38)));
        var bad = TapInsertRecordEvent.create().table("orders")
                .after(Map.of("value", new TapRawValue(BigInteger.TEN.pow(34).add(BigInteger.ONE))));
        assertThatThrownBy(() -> TapEventCodec.decodeChange(bad, codecs, Map.of()))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(RowValueError.INTEGER_NOT_EXACT));
    }

    private record DriverNumber(Number value) { }

    private record DriverGroup(Number number) { }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void registeredRawScalarReachesTheWriterOnce(boolean snapshot, @TempDir Path directory) throws Exception {
        var seen = new ArrayList<Number>();
        var source = new TapCodecsRegistry().registerToTapValue(DriverNumber.class, (value, type) -> {
            var number = ((DriverNumber) value).value();
            seen.add(number);
            return TapNumberValue.ofNumber(number);
        });
        var callbacks = new ArrayList<Object>();
        try (var writer = writer(directory, target -> target.registerFromTapValue(TapRawValue.class, raw -> {
            callbacks.add(raw.getValue());
            return raw.getValue();
        }))) {
            var exact = BigInteger.TEN.pow(38);
            var scalar = new DriverNumber(exact);
            var box = new TapRawValue(scalar);
            var input = TapInsertRecordEvent.create().table("orders").after(Map.of("data", box));
            var event = snapshot ? TapEventCodec.decodeSnapshotRow(input, source, Map.of())
                    : TapEventCodec.decodeChange(input, source, Map.of());
            writer.write(List.of(event)).toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertThat(writes).hasSize(1);
            assertThat(((TapInsertRecordEvent) writes.getFirst()).getAfter()).containsEntry("data", new BigDecimal(exact));
            assertThat(seen).containsExactly(exact);
            assertThat(callbacks).containsExactly(new BigDecimal(exact));
            assertThat(box.getValue()).isSameAs(scalar);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void registeredRawScalarCannotBypassPrecisionChecks(boolean snapshot, @TempDir Path directory) throws Exception {
        var source = new TapCodecsRegistry().registerToTapValue(DriverNumber.class,
                (value, type) -> TapNumberValue.ofNumber(((DriverNumber) value).value()));
        var invalid = BigInteger.TEN.pow(34).add(BigInteger.ONE);
        try (var writer = writer(directory)) {
            for (Number number : List.of(invalid, new BigDecimal(invalid))) {
                var input = TapInsertRecordEvent.create().table("orders").after(
                        Map.of("data", new TapRawValue(new DriverNumber(number))));
                assertThatThrownBy(() -> {
                    var row = snapshot ? TapEventCodec.decodeSnapshotRow(input, source, Map.of())
                            : TapEventCodec.decodeChange(input, source, Map.of());
                    writer.write(List.of(row)).toCompletableFuture().get(5, TimeUnit.SECONDS);
                }).isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(number instanceof BigInteger
                            ? RowValueError.INTEGER_NOT_EXACT : RowValueError.DECIMAL_NOT_EXACT);
                    assertThat(error.args()).containsExactly(Map.entry("targetType", "Decimal128"));
                    assertThat(error.getMessage()).doesNotContain(number.toString());
                });
                assertThat(writes).isEmpty();
            }
        }
    }

    @Test
    void aCodecReturningItsOwnScalarTypeIsNotAppliedAgain() {
        var seen = new ArrayList<DriverNumber>();
        var source = new TapCodecsRegistry().registerToTapValue(DriverNumber.class, (value, type) -> {
            seen.add((DriverNumber) value);
            return new TapRawValue(new DriverNumber(26L));
        });
        var original = new DriverNumber(25L);
        var direct = new DriverBox(new TapRaw(), original);
        var input = TapInsertRecordEvent.create().table("orders")
                .after(Map.of("data", new TapRawValue(direct)));
        var event = TapEventCodec.decodeChange(input, source, Map.of());
        var result = (TapInsertRecordEvent) TapEventCodec.encode(event, new TapCodecsRegistry());
        assertThat(result.getAfter()).containsEntry("data", new DriverNumber(26L));
        assertThat(seen).containsExactly(original);
        assertThat(direct.getValue()).isSameAs(original);
    }

    @Test
    void aSourceCodecCanIntroduceRegisteredChildren(@TempDir Path directory) throws Exception {
        var calls = new ArrayList<String>();
        var source = new TapCodecsRegistry().registerToTapValue(DriverGroup.class, (value, type) -> {
            calls.add("group");
            return new TapRawValue(List.of(new DriverNumber(((DriverGroup) value).number())));
        }).registerToTapValue(DriverNumber.class, (value, type) -> {
            calls.add("number");
            return TapNumberValue.ofNumber(((DriverNumber) value).value());
        });
        var wide = BigInteger.TEN.pow(38);
        var invalid = BigInteger.TEN.pow(34).add(BigInteger.ONE);
        try (var writer = writer(directory)) {
            for (boolean snapshot : List.of(true, false)) {
                for (Number number : List.of(wide, invalid, new BigDecimal(invalid))) {
                    calls.clear();
                    var input = TapInsertRecordEvent.create().table("orders").after(Map.of("data", new DriverGroup(number)));
                    var count = writes.size();
                    if (number.equals(wide)) {
                        var event = snapshot ? TapEventCodec.decodeSnapshotRow(input, source, Map.of())
                                : TapEventCodec.decodeChange(input, source, Map.of());
                        writer.write(List.of(event)).toCompletableFuture().get(5, TimeUnit.SECONDS);
                        assertThat(writes).hasSize(count + 1);
                        assertThat(((TapInsertRecordEvent) writes.getLast()).getAfter())
                                .containsEntry("data", List.of(new BigDecimal(wide)));
                    } else {
                        assertThatThrownBy(() -> {
                            if (snapshot) TapEventCodec.decodeSnapshotRow(input, source, Map.of());
                            else TapEventCodec.decodeChange(input, source, Map.of());
                        }).isInstanceOfSatisfying(TapstateException.class, failure -> {
                            assertThat(failure.code()).isEqualTo(number instanceof BigInteger
                                    ? RowValueError.INTEGER_NOT_EXACT : RowValueError.DECIMAL_NOT_EXACT);
                            assertThat(failure.args()).containsExactly(Map.entry("targetType", "Decimal128"));
                        });
                        assertThat(writes).hasSize(count);
                    }
                    assertThat(calls).containsExactly("group", "number");
                }
            }
        }
    }

    @Test
    void exactPdkNumbersReachTheCallbackFromBothNativeAndRegisteredSources(@TempDir Path directory) throws Exception {
        var source = new TapCodecsRegistry().registerToTapValue(DriverNumber.class,
                (value, type) -> TapNumberValue.ofNumber(((DriverNumber) value).value()));
        List<Number> values = List.of(9007199254740993L, Long.MAX_VALUE, BigInteger.ONE,
                BigInteger.ONE.shiftLeft(63), new BigDecimal("12345678901234567890.123400"));
        var input = TapInsertRecordEvent.create().table("orders").after(Map.of(
                "native", values.stream().map(TapNumberValue::ofNumber).toList(),
                "registered", values.stream().map(DriverNumber::new).toList()));
        var row = TapEventCodec.decodeSnapshotRow(input, source, Map.of());
        try (var writer = writer(directory)) {
            writer.write(List.of(row)).toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
        var expected = List.of(9007199254740993L, Long.MAX_VALUE, BigInteger.ONE,
                new BigDecimal(BigInteger.ONE.shiftLeft(63)), new BigDecimal("12345678901234567890.123400"));
        assertThat(((TapInsertRecordEvent) writes.getFirst()).getAfter())
                .containsEntry("native", expected).containsEntry("registered", expected);
        var target = new TapCodecsRegistry().registerFromTapValue(TapNumberValue.class,
                value -> "custom:" + value.numberValue());
        var custom = ((TapInsertRecordEvent) TapEventCodec.encode(row, target)).getAfter();
        var rendered = expected.stream().map(n -> "custom:" + n).toList();
        assertThat(custom).containsEntry("native", rendered).containsEntry("registered", rendered);
        var invalid = BigInteger.TEN.pow(34).add(BigInteger.ONE);
        for (Object n : List.of(TapNumberValue.ofNumber(invalid), new DriverNumber(invalid))) {
            var bad = TapInsertRecordEvent.create().table("orders").after(Map.of("n", n));
            assertThatThrownBy(() -> TapEventCodec.decodeChange(bad, source, Map.of()))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(RowValueError.INTEGER_NOT_EXACT));
        }
    }

    @Test
    void rawNumberMarkersKeepNestedWidthsAndRespectCustomConversions() {
        var source = new TapCodecsRegistry().registerToTapValue(DriverNumber.class,
                (value, type) -> new TapRawValue(((DriverNumber) value).value()));
        var wide = BigInteger.ONE.shiftLeft(63);
        var input = TapInsertRecordEvent.create().table("orders").after(Map.of(
                "explicit", new TapRawValue((short) 25), "custom", new DriverNumber((short) 25),
                "nested", List.of(new TapRawValue(1), new DriverNumber(wide))));
        var row = TapEventCodec.decodeChange(input, source, Map.of());
        // An older reader recursively unwraps unknown kinds, but its TapRawValue path
        // would expose a nested carrier as the connector's native value.
        var explicit = (io.tapstate.core.event.ConvertedValue) row.after().get("explicit");
        assertThat(explicit.valueKind()).isEqualTo("RawNumber");
        var target = new TapCodecsRegistry().registerFromTapValue(TapRawValue.class, raw ->
                raw.getValue().getClass().getSimpleName() + ":" + raw.getValue());
        assertThat(((TapInsertRecordEvent) TapEventCodec.encode(row, target)).getAfter())
                .containsEntry("explicit", "Short:25").containsEntry("custom", "Long:25")
                .containsEntry("nested", List.of("Integer:1", "BigDecimal:" + wide));
        var invalid = TapInsertRecordEvent.create().table("orders").after(Map.of(
                "nested", List.of(new DriverNumber(BigInteger.TEN.pow(34).add(BigInteger.ONE)))));
        assertThatThrownBy(() -> TapEventCodec.decodeSnapshotRow(invalid, source, Map.of()))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(RowValueError.INTEGER_NOT_EXACT));
    }

    @Test
    void numericArraysAreCheckedBeforeTheirCodecCanRoundTheInput() {
        var calls = new ArrayList<Class<?>>();
        var source = new TapCodecsRegistry();
        for (var type : List.of(BigInteger[].class, BigDecimal[].class)) {
            source.registerToTapValue(type, (value, field) -> {
                calls.add(value.getClass());
                return new TapRawValue(List.of(((Number[]) value)[0].doubleValue()));
            });
        }
        source.registerToTapValue(Object[].class, (value, field) -> {
            calls.add(value.getClass());
            return new TapRawValue(0d);
        });
        var integer = BigInteger.TEN.pow(34).add(BigInteger.ONE);
        for (boolean snapshot : List.of(true, false)) {
            for (Number value : List.of(integer, new BigDecimal(integer))) {
                Object array = value instanceof BigInteger n ? new BigInteger[] { n }
                        : new BigDecimal[] { (BigDecimal) value };
                var nested = new Object[] { Map.of("items", List.of(new TapRawValue(array))) };
                var fallback = new TapRawValue();
                fallback.setOriginValue(value);
                for (Object input : List.of(array, nested, new Object[] { TapNumberValue.ofNumber(value) },
                        new Object[] {new TapRawValue(fallback)})) {
                    var event = TapInsertRecordEvent.create().table("orders").after(Map.of("a", input));
                    assertThatThrownBy(() -> {
                        if (snapshot) TapEventCodec.decodeSnapshotRow(event, source, Map.of());
                        else TapEventCodec.decodeChange(event, source, Map.of());
                    }).isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(value instanceof BigInteger
                                ? RowValueError.INTEGER_NOT_EXACT : RowValueError.DECIMAL_NOT_EXACT);
                        assertThat(failure.args()).containsOnly(Map.entry("targetType", "Decimal128"));
                        assertThat(failure.getMessage()).doesNotContain(value.toString());
                    });
                }
                assertThat(calls).isEmpty();
            }
        }
        TapEventCodec.decodeChange(TapInsertRecordEvent.create().table("orders").after(
                Map.of("a", new BigInteger[] { BigInteger.TEN }, "b", new BigDecimal[] { BigDecimal.ONE })),
                source, Map.of());
        assertThat(calls).containsExactlyInAnyOrder(BigInteger[].class, BigDecimal[].class);
    }

    private static final class DriverMap extends java.util.LinkedHashMap<String, Object> {}
    private static final class DriverList extends ArrayList<Object> {}

    @Test
    void registeredContainersCannotRoundBoxedChildrenBeforeTheyAreChecked() {
        var calls = new ArrayList<Class<?>>();
        var source = new TapCodecsRegistry().registerToTapValue(DriverNumber.class, (raw, field) ->
                TapNumberValue.ofNumber(((DriverNumber) raw).value()));
        for (var type : List.of(DriverMap.class, DriverList.class)) {
            source.registerToTapValue(type, (raw, field) -> {
                calls.add(raw.getClass());
                Object child = raw instanceof DriverMap map ? map.get("n") : ((DriverList) raw).getFirst();
                return new TapRawValue(((TapNumberValue) child).getValue());
            });
        }
        var bad = BigInteger.TEN.pow(34).add(BigInteger.ONE);
        for (Number number : List.of(bad, new BigDecimal(bad))) {
            for (Object box : List.of(TapNumberValue.ofNumber(number), new DriverNumber(number))) {
                var map = new DriverMap();
                map.put("n", box);
                var list = new DriverList();
                list.add(box);
                for (Object container : List.of(map, list)) {
                    var event = TapInsertRecordEvent.create().table("orders").after(Map.of("v", container));
                    for (boolean snapshot : List.of(true, false)) {
                        assertThatThrownBy(() -> {
                            if (snapshot) TapEventCodec.decodeSnapshotRow(event, source, Map.of());
                            else TapEventCodec.decodeChange(event, source, Map.of());
                        }).isInstanceOfSatisfying(TapstateException.class, failure -> {
                            assertThat(failure.code()).isEqualTo(number instanceof BigInteger
                                    ? RowValueError.INTEGER_NOT_EXACT : RowValueError.DECIMAL_NOT_EXACT);
                            assertThat(failure.args()).containsOnly(Map.entry("targetType", "Decimal128"));
                            assertThat(failure.getMessage()).doesNotContain(number.toString());
                        });
                    }
                }
            }
        }
        assertThat(calls).isEmpty();
    }

    @Test
    void parentCanReuseAConvertedListWithoutRerunningItsCodec(@TempDir Path directory) throws Exception {
        try (var writer = writer(directory)) {
            for (boolean snapshot : List.of(true, false)) {
                var calls = new ArrayList<Object>();
                var source = new TapCodecsRegistry().registerToTapValue(DriverList.class, (raw, field) -> {
                    calls.add("list");
                    java.util.Collections.reverse((DriverList) raw);
                    return new TapRawValue(raw);
                }).registerToTapValue(DriverMap.class, (raw, field) -> {
                    calls.add("parent");
                    var child = (TapRawValue) ((DriverMap) raw).get("child");
                    return new TapMapValue(Map.of("child", child.getValue()));
                }).registerToTapValue(DriverNumber.class, (raw, field) -> {
                    calls.add(((DriverNumber) raw).value());
                    return TapNumberValue.ofNumber(((DriverNumber) raw).value());
                });
                var list = new DriverList();
                list.add(new DriverNumber(1L));
                list.add(new DriverNumber(2L));
                var map = new DriverMap();
                map.put("child", list);
                var input = TapInsertRecordEvent.create().table("orders").after(Map.of("v", map));
                var row = snapshot ? TapEventCodec.decodeSnapshotRow(input, source, Map.of())
                        : TapEventCodec.decodeChange(input, source, Map.of());
                writer.write(List.of(row)).toCompletableFuture().get(5, TimeUnit.SECONDS);
                assertThat(calls).containsExactly(1L, 2L, "list", "parent");
                assertThat(((TapInsertRecordEvent) writes.getLast()).getAfter())
                        .containsEntry("v", Map.of("child", List.of(2L, 1L)));
                assertThat(list).containsExactly(new DriverNumber(2L), new DriverNumber(1L));
                assertThat(map.get("child")).isSameAs(list);
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"true,true", "true,false", "false,true", "false,false"})
    void sharedPayloadHasOneConvertedImageAcrossColumns(boolean first, boolean wrapped, @TempDir Path directory) throws Exception {
        var exact = BigInteger.TEN.pow(38);
        try (var writer = writer(directory)) {
            for (boolean snapshot : List.of(true, false)) {
                var list = new ArrayList<Object>();
                var box = new TapRawValue(list);
                var map = new DriverMap();
                map.put("child", wrapped ? box : list);
                var values = new java.util.LinkedHashMap<String, Object>();
                if (first) values.put("shared", box);
                values.put("parent", map);
                if (!first) values.put("shared", box);
                var calls = new ArrayList<Object>();
                var source = new TapCodecsRegistry().registerToTapValue(DriverMap.class, (raw, field) -> {
                    calls.add("parent");
                    list.add(new DriverNumber(exact));
                    return new TapMapValue((DriverMap) raw);
                }).registerToTapValue(DriverNumber.class, (raw, field) -> {
                    calls.add(((DriverNumber) raw).value());
                    return TapNumberValue.ofNumber(((DriverNumber) raw).value());
                });
                var input = TapInsertRecordEvent.create().table("orders").after(values);
                var row = snapshot ? TapEventCodec.decodeSnapshotRow(input, source, Map.of())
                        : TapEventCodec.decodeChange(input, source, Map.of());
                writer.write(List.of(row)).toCompletableFuture().get(5, TimeUnit.SECONDS);
                var expected = List.of(new BigDecimal(exact));
                assertThat(((TapInsertRecordEvent) writes.getLast()).getAfter())
                        .containsEntry("shared", expected).containsEntry("parent", Map.of("child", expected));
                assertThat(calls).containsExactly("parent", exact);
                assertThat(box.getValue()).isSameAs(list);
                assertThat(list).containsExactly(new DriverNumber(exact));
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void parentCodecMayEditAnAlreadyConvertedChild(boolean replace, @TempDir Path directory) throws Exception {
        var bad = BigInteger.TEN.pow(34).add(BigInteger.ONE);
        var exact = BigInteger.TEN.pow(38);
        try (var writer = writer(directory)) {
            for (Number number : List.of(exact, bad, new BigDecimal(bad))) {
                for (boolean snapshot : List.of(true, false)) {
                    var children = new ArrayList<Object>();
                    var calls = new ArrayList<Object>();
                    var source = new TapCodecsRegistry().registerToTapValue(DriverGroup.class, (raw, field) -> {
                        calls.add("group");
                        return new TapRawValue(children);
                    }).registerToTapValue(DriverMap.class, (raw, field) -> {
                        calls.add("parent");
                        assertThat(((TapRawValue) ((DriverMap) raw).get("child")).getValue()).isSameAs(children);
                        if (replace) ((TapRawValue) ((DriverMap) raw).get("child")).setValue(new DriverNumber(number));
                        else children.add(new DriverNumber(number));
                        return new TapMapValue((DriverMap) raw);
                    }).registerToTapValue(DriverNumber.class, (raw, field) -> {
                        calls.add(((DriverNumber) raw).value());
                        return TapNumberValue.ofNumber(((DriverNumber) raw).value());
                    });
                    var map = new DriverMap();
                    map.put("child", new DriverGroup(number));
                    var input = TapInsertRecordEvent.create().table("orders").after(Map.of("v", map));
                    java.util.function.Supplier<Envelope> read = () -> snapshot
                            ? TapEventCodec.decodeSnapshotRow(input, source, Map.of())
                            : TapEventCodec.decodeChange(input, source, Map.of());
                    if (number.equals(exact)) {
                        writer.write(List.of(read.get())).toCompletableFuture().get(5, TimeUnit.SECONDS);
                        assertThat(((TapInsertRecordEvent) writes.getLast()).getAfter())
                                .containsEntry("v", Map.of("child", replace ? new BigDecimal(exact) : List.of(new BigDecimal(exact))));
                    } else {
                        assertThatThrownBy(read::get).isInstanceOfSatisfying(TapstateException.class, failure -> {
                            assertThat(failure.code()).isEqualTo(number instanceof BigInteger
                                    ? RowValueError.INTEGER_NOT_EXACT : RowValueError.DECIMAL_NOT_EXACT);
                            assertThat(failure.args()).containsOnly(Map.entry("targetType", "Decimal128"));
                        });
                    }
                    assertThat(calls).containsExactly("group", "parent", number);
                    if (replace) assertThat(children).isEmpty();
                    else assertThat(children).containsExactly(new DriverNumber(number));
                }
            }
        }
        assertThat(writes).hasSize(2);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"reuse,true", "reuse,false", "copy,true", "copy,false",
            "decline,true", "decline,false", "null,true", "null,false",
            "existing,true", "existing,false", "childDeclines,true", "childNull,true", "payload,true", "newArray,true"})
    void codecsCanAddAndReplaceNumbersInTheirOwnContainers(String mode, boolean nested, @TempDir Path directory)
            throws Exception {
        boolean reuse = !mode.equals("copy");
        boolean decline = mode.equals("decline");
        boolean payload = mode.equals("payload") || mode.equals("newArray");
        boolean existing = payload || mode.equals("existing") || mode.startsWith("child");
        var bad = BigInteger.TEN.pow(34).add(BigInteger.ONE);
        var exact = BigInteger.TEN.pow(38);
        try (var writer = writer(directory)) {
            for (boolean snapshot : List.of(true, false)) {
                for (boolean map : List.of(true, false)) {
                    for (Number value : List.of(exact, bad, new BigDecimal(bad))) {
                        var calls = new ArrayList<Object>();
                        var arrays = new java.util.concurrent.atomic.AtomicInteger();
                        Object added = mode.equals("newArray") ? new Object[] {new DriverNumber(value)}
                                : nested ? new DriverNumber[] {new DriverNumber(value)} : new DriverNumber(value);
                        var source = new TapCodecsRegistry().registerToTapValue(DriverNumber.class, (child, field) -> {
                            var number = ((DriverNumber) child).value();
                            calls.add(number);
                            return TapNumberValue.ofNumber(number);
                        }).registerToTapValue(Object[].class, (raw, field) -> {
                            if (raw == added) {
                                arrays.incrementAndGet();
                                return new TapRawValue(raw);
                            }
                            calls.add("unrelated");
                            return new TapRawValue(0L);
                        }).registerToTapValue(DriverMap.class, (raw, field) -> {
                            calls.add("container");
                            var items = (DriverMap) raw;
                            if (payload) items.put("first", ((TapRawValue) items.get("first")).getValue());
                            items.put("replaced", new DriverNumber(2L));
                            items.put("added", added);
                            if (mode.equals("null")) return null;
                            if (decline) return new io.tapdata.entity.schema.value.TapStringValue(null);
                            return new TapMapValue(reuse ? items : new java.util.LinkedHashMap<>(items));
                        }).registerToTapValue(DriverList.class, (raw, field) -> {
                            calls.add("container");
                            var items = (DriverList) raw;
                            if (payload) items.set(0, ((TapRawValue) items.getFirst()).getValue());
                            items.set(1, new DriverNumber(2L));
                            items.add(added);
                            if (mode.equals("null")) return null;
                            if (decline) return new io.tapdata.entity.schema.value.TapStringValue(null);
                            return new TapArrayValue(reuse ? items : new ArrayList<>(items));
                        });
                        var items = new DriverMap();
                        if (mode.startsWith("child")) source.registerToTapValue(DriverNumber[].class,
                                (raw, field) -> {
                                    arrays.incrementAndGet();
                                    return mode.equals("childNull") ? null : new io.tapdata.entity.schema.value.TapStringValue(null);
                                });
                        Object first = existing ? new DriverNumber[] {new DriverNumber(1L)} : new DriverNumber(1L);
                        items.put("first", first);
                        items.put("replaced", "previous");
                        var list = new DriverList();
                        list.addAll(items.values());
                        var event = TapInsertRecordEvent.create().table("orders").after(Map.of("v", map ? items : list));
                        java.util.function.Supplier<Envelope> read = () -> snapshot
                                ? TapEventCodec.decodeSnapshotRow(event, source, Map.of())
                                : TapEventCodec.decodeChange(event, source, Map.of());
                        if (value.equals(exact)) {
                            writer.write(List.of(read.get())).toCompletableFuture().get(5, TimeUnit.SECONDS);
                            var target = ((TapInsertRecordEvent) writes.getLast()).getAfter();
                            Object number = nested ? new Object[] {new BigDecimal(exact)} : new BigDecimal(exact);
                            Object delivered = existing ? new Object[] {1L} : 1L;
                            assertThat(target.get("v")).usingRecursiveComparison().isEqualTo(map
                                    ? Map.of("first", delivered, "replaced", 2L, "added", number)
                                    : List.of(delivered, 2L, number));
                        } else {
                            assertThatThrownBy(read::get).isInstanceOfSatisfying(TapstateException.class, failure -> {
                                assertThat(failure.code()).isEqualTo(value instanceof BigInteger
                                        ? RowValueError.INTEGER_NOT_EXACT : RowValueError.DECIMAL_NOT_EXACT);
                                assertThat(failure.args()).containsOnly(Map.entry("targetType", "Decimal128"));
                            });
                        }
                        assertThat(calls).containsExactly(1L, "container", 2L, value);
                        assertThat(arrays).hasValue(mode.startsWith("child") ? 2 : mode.equals("newArray") ? 1 : 0);
                        Object retained = map ? items.get("first") : list.getFirst();
                        if (payload) assertThat(retained).isNotSameAs(first);
                        else assertThat(retained).isSameAs(first);
                        if (existing) assertThat((DriverNumber[]) first).containsExactly(new DriverNumber(1L));
                        assertThat(map ? items.get("added") : list.getLast()).isSameAs(added);
                    }
                }
            }
        }
        assertThat(writes).hasSize(4);
    }

    @Test
    void anArrayCodecMayReuseTheOriginalPayload(@TempDir Path directory) throws Exception {
        var calls = new ArrayList<String>();
        var source = new TapCodecsRegistry().registerToTapValue(DriverNumber[].class, (value, type) -> {
            calls.add("array");
            return new TapRawValue(value);
        }).registerToTapValue(DriverNumber.class, (value, type) -> {
            calls.add("number");
            return TapNumberValue.ofNumber(((DriverNumber) value).value());
        });
        var integer = BigInteger.TEN.pow(38);
        var original = new DriverNumber[] {new DriverNumber(integer)};
        var invalid = new DriverNumber[] {new DriverNumber(BigInteger.TEN.pow(34).add(BigInteger.ONE))};
        try (var writer = writer(directory)) {
            for (boolean snapshot : List.of(true, false)) {
                calls.clear();
                var input = TapInsertRecordEvent.create().table("orders").after(Map.of("data", original));
                var event = snapshot ? TapEventCodec.decodeSnapshotRow(input, source, Map.of())
                        : TapEventCodec.decodeChange(input, source, Map.of());
                writer.write(List.of(event)).toCompletableFuture().get(5, TimeUnit.SECONDS);
                var output = ((TapInsertRecordEvent) writes.getLast()).getAfter();
                assertThat((Object[]) output.get("data")).containsExactly(new BigDecimal(integer));
                assertThat(calls).containsExactly("array", "number");
                assertThat(original[0].value()).isSameAs(integer);
                calls.clear();
                var bad = TapInsertRecordEvent.create().table("orders").after(Map.of("data", invalid));
                assertThatThrownBy(() -> {
                    if (snapshot) TapEventCodec.decodeSnapshotRow(bad, source, Map.of());
                    else TapEventCodec.decodeChange(bad, source, Map.of());
                }).isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(RowValueError.INTEGER_NOT_EXACT);
                    assertThat(failure.args()).containsExactly(Map.entry("targetType", "Decimal128"));
                });
                assertThat(calls).containsExactly("array", "number");
            }
        }
        assertThat(writes).hasSize(2);
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"decline,true", "decline,false", "unrelated,true", "unrelated,false"})
    void arrayConversionUsesOnlyTheSourceClass(String registration, boolean exact, @TempDir Path directory) throws Exception {
        var calls = new ArrayList<String>();
        var source = new TapCodecsRegistry().registerToTapValue(DriverNumber.class, (value, type) -> {
            calls.add("number");
            return TapNumberValue.ofNumber(((DriverNumber) value).value());
        });
        boolean decline = registration.equals("decline");
        if (decline) source.registerToTapValue(DriverNumber[].class, (value, type) -> {
            calls.add("array");
            return new io.tapdata.entity.schema.value.TapStringValue(null);
        });
        source.registerToTapValue(Object[].class, (value, type) -> {
            calls.add("unrelated");
            return new TapRawValue(((TapNumberValue) ((Object[]) value)[0]).getValue());
        });
        var number = exact ? BigInteger.TEN.pow(38) : BigInteger.TEN.pow(34).add(BigInteger.ONE);
        var original = new DriverNumber[] {new DriverNumber(number)};
        try (var writer = writer(directory)) {
            for (var snapshot : List.of(true, false)) {
                calls.clear();
                var input = TapInsertRecordEvent.create().table("orders").after(Map.of("data", original));
                java.util.function.Supplier<Envelope> decode = () -> snapshot
                        ? TapEventCodec.decodeSnapshotRow(input, source, Map.of())
                        : TapEventCodec.decodeChange(input, source, Map.of());
                if (exact) {
                    writer.write(List.of(decode.get())).toCompletableFuture().get(5, TimeUnit.SECONDS);
                    var output = ((TapInsertRecordEvent) writes.getLast()).getAfter();
                    assertThat(output.get("data")).as("calls %s", calls).isEqualTo(new Object[] {new BigDecimal(number)});
                } else {
                    assertThatThrownBy(decode::get).isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(RowValueError.INTEGER_NOT_EXACT);
                        assertThat(failure.args()).containsOnly(Map.entry("targetType", "Decimal128"));
                    });
                }
                assertThat(calls).containsExactlyElementsOf(decline ? List.of("array", "number") : List.of("number"));
                assertThat(original[0].value()).isSameAs(number);
            }
        }
        assertThat(writes).hasSize(exact ? 2 : 0);
    }

    @Test
    void registeredNumbersInReferenceArraysFollowTheSourceCodec(@TempDir Path directory) throws Exception {
        var source = new TapCodecsRegistry().registerToTapValue(DriverNumber.class,
                (value, type) -> TapNumberValue.ofNumber(((DriverNumber) value).value()));
        var integer = BigInteger.TEN.pow(38);
        var original = new DriverNumber[] {new DriverNumber(integer)};
        var values = new Object[] {original, new byte[] {1, 2}};
        try (var writer = writer(directory)) {
            var input = TapInsertRecordEvent.create().table("orders")
                    .after(Map.of("plain", values, "raw", new TapRawValue(values)));
            writer.write(List.of(TapEventCodec.decodeChange(input, source, Map.of())))
                    .toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
        var output = ((TapInsertRecordEvent) writes.getFirst()).getAfter();
        for (String key : List.of("plain", "raw")) {
            var array = (Object[]) output.get(key);
            assertThat((Object[]) array[0]).containsExactly(new BigDecimal(integer));
            assertThat(array[1]).isEqualTo(new byte[] {1, 2});
        }
        assertThat(original[0].value()).isSameAs(integer);
    }

    @Test
    void registeredNumbersCannotBypassDecimalChecksInsideReferenceArrays() {
        var source = new TapCodecsRegistry().registerToTapValue(DriverNumber.class,
                (value, type) -> TapNumberValue.ofNumber(((DriverNumber) value).value()));
        var invalid = BigInteger.TEN.pow(34).add(BigInteger.ONE);
        for (Number number : List.of(invalid, new BigDecimal(invalid))) {
            var expected = number instanceof BigInteger ? RowValueError.INTEGER_NOT_EXACT : RowValueError.DECIMAL_NOT_EXACT;
            var nested = new Object[] {new DriverNumber[] {new DriverNumber(number)}};
            for (Object value : List.of(nested, new TapRawValue(nested), new TapRawValue(List.of(new DriverNumber(number))),
                    new TapArrayValue(List.of(new DriverNumber(number))), new TapMapValue(Map.of("n", new DriverNumber(number))),
                    new TapRawValue(Map.of("n", new DriverNumber(number))), new TapRawValue(List.of(Map.of("n", nested))))) {
                var input = TapInsertRecordEvent.create().table("orders").after(Map.of("array", value));
                assertThatThrownBy(() -> TapEventCodec.decodeChange(input, source, Map.of()))
                        .isInstanceOfSatisfying(TapstateException.class, failure -> {
                            assertThat(failure.code()).isEqualTo(expected);
                            assertThat(failure.args()).containsExactly(Map.entry("targetType", "Decimal128"));
                        });
            }
        }
    }

    @Test
    void rawReferenceArraysDeliverExactValuesAndKeepBinaryLeaves(@TempDir Path directory) throws Exception {
        var wide = BigInteger.TEN.pow(38);
        var clock = ZonedDateTime.parse("2026-11-01T01:30:12.123456789-04:00[America/New_York]");
        var binary = new byte[] {1, 2};
        var values = new Object[] {new Object[] {wide, clock}, binary};
        var input = TapInsertRecordEvent.create().table("orders").after(Map.of("array", new TapRawValue(values)));
        try (var writer = writer(directory)) {
            writer.write(List.of(TapEventCodec.decodeChange(input, new TapCodecsRegistry(), Map.of())))
                    .toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
        var array = (Object[]) ((TapInsertRecordEvent) writes.getFirst()).getAfter().get("array");
        assertThat((Object[]) array[0]).containsExactly(new BigDecimal(wide), clock);
        assertThat(array[1]).isEqualTo(binary);
        assertThat(((Object[]) values[0])[0]).isSameAs(wide);
    }

    @Test
    void referenceArraysRejectLossyNumbersBeforeAnyCallback(@TempDir Path directory) {
        var invalid = BigInteger.TEN.pow(34).add(BigInteger.ONE);
        var ordinary = Envelope.insert(1L, "orders", Map.of("id", 1L), null);
        try (var writer = writer(directory)) {
            for (Number number : List.of(invalid, new BigDecimal(invalid))) {
                var code = number instanceof BigInteger ? RowValueError.INTEGER_NOT_EXACT : RowValueError.DECIMAL_NOT_EXACT;
                var nested = new Object[] {Map.of("nested", new Number[] {number})};
                var input = TapInsertRecordEvent.create().table("orders").after(Map.of("array", new TapRawValue(nested)));
                assertThatThrownBy(() -> TapEventCodec.decodeChange(input, new TapCodecsRegistry(), Map.of()))
                        .isInstanceOfSatisfying(TapstateException.class, failure -> {
                            assertThat(failure.code()).isEqualTo(code);
                            assertThat(failure.args()).containsExactly(Map.entry("targetType", "Decimal128"));
                        });
                var last = Envelope.insert(2L, "orders", Map.of("array", nested), null);
                assertThatThrownBy(() -> writer.write(List.of(ordinary, last)).toCompletableFuture().get(5, TimeUnit.SECONDS))
                        .cause().isInstanceOfSatisfying(TapstateException.class, failure -> {
                            assertThat(failure.code()).isEqualTo(code);
                            assertThat(failure.args()).containsExactly(Map.entry("targetType", "Decimal128"));
                        });
            }
        }
        assertThat(writes).isEmpty();
    }

    @Test
    void rawContainersDeliverNativeClocksAtEveryDepth(@TempDir Path directory) throws Exception {
        var zone = ZonedDateTime.parse("2026-11-01T01:30:12.123456789-04:00[America/New_York]");
        var list = List.of(zone.toLocalDateTime(), Map.of("zone", zone, "offset", zone.toOffsetDateTime()));
        var map = Map.of("times", list, "time", zone.toLocalTime());
        var input = TapInsertRecordEvent.create().table("orders")
                .after(Map.of("list", new TapRawValue(list), "map", new TapRawValue(map)));
        try (var writer = writer(directory)) {
            writer.write(List.of(TapEventCodec.decodeChange(input, new TapCodecsRegistry(), Map.of())))
                    .toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
        assertThat(((TapInsertRecordEvent) writes.getFirst()).getAfter()).containsEntry("list", list).containsEntry("map", map);
    }

    private static final class DriverBox extends TapValue<Object, TapType> {
        private final TapType type;

        DriverBox(TapType type, Object payload) {
            this.type = type;
            value = payload;
        }

        @Override public TapType createDefaultTapType() { return type; }
        @Override public Class<? extends TapType> tapTypeClass() { return type.getClass(); }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"map,true", "array,true", "raw,true", "map,false", "array,false", "raw,false"})
    void connectorBoxesConvertRegisteredMembersOnce(String kind, boolean exact, @TempDir Path directory) throws Exception {
        var calls = new ArrayList<Number>();
        var source = new TapCodecsRegistry().registerToTapValue(DriverNumber.class, (raw, field) -> {
            var number = ((DriverNumber) raw).value();
            calls.add(number);
            return TapNumberValue.ofNumber(number);
        }).registerToTapValue(DriverGroup.class, (raw, field) -> {
            var leaf = new DriverNumber(((DriverGroup) raw).number());
            return driverContainer(kind, leaf);
        });
        var wide = BigInteger.TEN.pow(38);
        var invalid = BigInteger.TEN.pow(34).add(BigInteger.ONE);
        List<Number> numbers = exact ? List.of(wide, new BigDecimal("7.00")) : List.of(invalid, new BigDecimal(invalid));
        try (var writer = writer(directory)) {
            for (boolean snapshot : List.of(true, false)) {
                for (Number number : numbers) {
                    var direct = driverContainer(kind, new DriverNumber(number));
                    direct.setOriginType("driver");
                    direct.setTapType(direct.createDefaultTapType());
                    var payload = direct.getValue();
                    for (Object value : List.of(new DriverGroup(number), direct)) {
                        var input = TapInsertRecordEvent.create().table("orders").after(Map.of("v", value));
                        java.util.function.Supplier<Envelope> decode = () -> snapshot
                                ? TapEventCodec.decodeSnapshotRow(input, source, Map.of())
                                : TapEventCodec.decodeChange(input, source, Map.of());
                        calls.clear();
                        if (!exact) {
                            assertThatThrownBy(decode::get).isInstanceOfSatisfying(TapstateException.class, failure -> {
                                assertThat(failure.code()).isEqualTo(number instanceof BigInteger
                                        ? RowValueError.INTEGER_NOT_EXACT : RowValueError.DECIMAL_NOT_EXACT);
                                assertThat(failure.args()).containsExactly(Map.entry("targetType", "Decimal128"));
                                assertThat(failure.getMessage()).doesNotContain(number.toString());
                            });
                        } else {
                            var event = decode.get();
                            if (value == direct) {
                                var box = (io.tapstate.core.event.ConvertedValue) event.after().get("v");
                                assertThat(box.originType()).isEqualTo("driver");
                                assertThat(box.typeDescription()).isNotNull();
                            }
                            writer.write(List.of(event)).toCompletableFuture().get(5, TimeUnit.SECONDS);
                            var expected = number.equals(wide) ? new BigDecimal(wide) : number;
                            assertThat(((TapInsertRecordEvent) writes.getLast()).getAfter()).containsOnly(
                                    Map.entry("v", kind.equals("map") ? Map.of("n", expected) : List.of(expected)));
                        }
                        assertThat(calls).containsExactly(number);
                        assertThat(direct.getValue()).isSameAs(payload);
                        assertThat(payload).isEqualTo(driverContainer(kind, new DriverNumber(number)).getValue());
                    }
                }
            }
        }
        assertThat(writes).hasSize(exact ? 8 : 0);
    }

    private static DriverBox driverContainer(String kind, DriverNumber leaf) {
        return switch (kind) {
            case "map" -> new DriverBox(new TapMap(), Map.of("n", leaf));
            case "array" -> new DriverBox(new TapArray(), List.of(leaf));
            default -> new DriverBox(new TapRaw(), List.of(leaf));
        };
    }

    @Test
    void connectorRawNumbersMatchStandardBoxesWithoutChangingRegisteredConversions() {
        var source = new TapCodecsRegistry().registerToTapValue(DriverNumber.class,
                (raw, field) -> new DriverBox(new TapRaw(), ((DriverNumber) raw).value()));
        var target = new TapCodecsRegistry().registerFromTapValue(TapRawValue.class, TapRawValue::getValue);
        for (Number number : List.of((short) 25, 25, 25L, new BigDecimal("7.00"), BigInteger.TEN.pow(38))) {
            var row = Map.<String, Object>of("standard", new TapRawValue(number),
                    "direct", new DriverBox(new TapRaw(), number), "registered", new DriverNumber(number));
            var input = TapInsertRecordEvent.create().table("orders").after(row);
            var event = TapEventCodec.decodeChange(input, source, Map.of());
            var output = ((TapInsertRecordEvent) TapEventCodec.encode(event, target)).getAfter();
            Object expected = number instanceof BigInteger n ? new BigDecimal(n) : number;
            assertThat(output).containsEntry("standard", expected).containsEntry("direct", expected)
                    .containsEntry("registered", number instanceof Short || number instanceof Integer ? 25L : expected);
        }
    }

    private record DriverClock(Object value) { }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void registeredRawClocksRetainTheirOriginalZoneForTheReverseCodec(boolean custom, @TempDir Path directory)
            throws Exception {
        var first = ZonedDateTime.parse("2026-11-01T01:30:12.123456789-04:00[America/New_York]");
        var second = first.withLaterOffsetAtOverlap();
        var values = List.of(first, second, first.toOffsetDateTime(), second.toOffsetDateTime(), first.toLocalDateTime());
        var source = new TapCodecsRegistry().registerToTapValue(DriverClock.class,
                (value, type) -> custom ? new DriverBox(new TapRaw(), ((DriverClock) value).value())
                        : new TapRawValue(((DriverClock) value).value()));
        var registered = values.stream().map(DriverClock::new).toList();
        var direct = values.stream().map(value -> custom ? new DriverBox(new TapRaw(), value) : new TapRawValue(value)).toList();
        var input = TapInsertRecordEvent.create().table("orders").after(Map.of("values", registered, "direct", direct));
        var target = new TapCodecsRegistry().registerFromTapValue(TapRawValue.class, raw -> new DriverClock(raw.getValue()));
        try (var writer = writer(directory)) {
            for (var event : List.of(TapEventCodec.decodeSnapshotRow(input, source, Map.of()),
                    TapEventCodec.decodeChange(input, source, Map.of()))) {
                writer.write(List.of(event)).toCompletableFuture().get(5, TimeUnit.SECONDS);
                assertThat(((TapInsertRecordEvent) writes.getLast()).getAfter())
                        .isEqualTo(Map.of("values", values, "direct", values));
                assertThat(((TapInsertRecordEvent) TapEventCodec.encode(event, target)).getAfter())
                        .isEqualTo(Map.of("values", registered, "direct", registered));
            }
        }
    }

    @Test
    void aWideIntegerInALaterRowPreventsTheEntireWrite(@TempDir Path directory) {
        var ordinary = Envelope.insert(1L, "orders", Map.of("id", 1L), null);
        var integer = BigInteger.TEN.pow(34).add(BigInteger.ONE);
        try (var writer = writer(directory)) {
            for (var number : List.of(integer, retainedRaw(integer), retainedNumber(integer, "ExactNumber"),
                    retainedNumber(integer, "RawNumber"),
                    new io.tapstate.core.event.ConvertedValue(integer, "numeric"),
                    new io.tapstate.core.event.ConvertedValue(List.of(integer), "array"),
                    new io.tapstate.core.event.ConvertedValue(Map.of("n", integer), "map"),
                    new io.tapstate.core.event.ConvertedValue(integer, "numeric", "TapNumberValue", null, null),
                    new io.tapstate.core.event.ConvertedValue(integer, null, "ExactNumber", null, null),
                    new io.tapstate.core.event.ConvertedValue(integer, null, "RawNumber", null, null))) {
                var invalid = Envelope.insert(2L, "orders", Map.of("nested", List.of(number)), null);
                assertThatThrownBy(() -> writer.write(List.of(ordinary, invalid)).toCompletableFuture().get(5, TimeUnit.SECONDS))
                        .cause().isInstanceOfSatisfying(TapstateException.class, failure -> {
                            assertThat(failure.code()).isEqualTo(RowValueError.INTEGER_NOT_EXACT);
                            assertThat(failure.args()).containsExactly(Map.entry("targetType", "Decimal128"));
                            assertThat(failure.getMessage()).doesNotContain(integer.toString());
                        });
            }
        }
        assertThat(writes).isEmpty();
    }

    @Test
    void anInexactDecimalInALaterRowPreventsTheEntireWrite(@TempDir Path directory) {
        var ordinary = Envelope.insert(1L, "orders", Map.of("id", 1L), null);
        var invalid = new BigDecimal("12345678901234567890123456789012345.67");
        try (var writer = writer(directory)) {
            for (Object value : List.of(invalid, retainedNumber(invalid, "RawNumber"), retainedNumber(invalid, "ExactNumber"),
                    new io.tapstate.core.event.ConvertedValue(List.of(invalid), "array"),
                    new io.tapstate.core.event.ConvertedValue(Map.of("n", invalid), "map"),
                    new io.tapstate.core.event.ConvertedValue(invalid, null,
                    "ExactNumber", null, null))) {
                var last = Envelope.insert(2L, "orders", Map.of("nested", List.of(value)), null);
                assertThatThrownBy(() -> writer.write(List.of(ordinary, last)).toCompletableFuture().get(5, TimeUnit.SECONDS))
                        .cause().isInstanceOfSatisfying(TapstateException.class, failure -> {
                            assertThat(failure.code()).isEqualTo(RowValueError.DECIMAL_NOT_EXACT);
                            assertThat(failure.args()).containsExactly(Map.entry("targetType", "Decimal128"));
                            assertThat(failure.getMessage()).doesNotContain(invalid.toString());
                        });
            }
        }
        assertThat(writes).isEmpty();
    }

    private static Object retainedNumber(Number value, String kind) {
        return retainedRaw(new io.tapstate.core.event.ConvertedValue(value, null, kind, null, null));
    }

    private static Object retainedRaw(Object value) {
        return new io.tapstate.core.event.ConvertedValue(value, null, "TapRawValue", null, null);
    }

    @Test
    void nestedBoxesReachTheRawCodecAsExactValues(@TempDir Path directory) throws Exception {
        var wide = BigInteger.TEN.pow(38);
        var zone = ZonedDateTime.parse("2026-11-01T01:30:12.123456789-04:00[America/New_York]");
        var values = List.of(wide, (short) 7, zone, zone.toOffsetDateTime(), zone.toLocalDateTime(),
                Map.of("items", List.of(7, wide)));
        var boxes = new ArrayList<Object>();
        boxes.add(TapNumberValue.ofNumber(wide));
        boxes.add(TapNumberValue.ofNumber(9007199254740993L));
        values.forEach(value -> boxes.add(new TapRawValue(value)));
        var observed = new ArrayList<Object>();
        try (var writer = writer(directory, codecs -> codecs.registerFromTapValue(TapRawValue.class, raw -> {
            assertThat(raw.getOriginType()).isEqualTo("outer");
            assertThat(raw.getTapType().getCannotWrite()).isTrue();
            observed.add(raw.getValue());
            return raw.getValue();
        }))) {
            for (Object inner : boxes) {
                var raw = new TapRawValue(inner);
                var type = new io.tapdata.entity.schema.type.TapRaw();
                type.setCannotWrite(true);
                raw.setTapType(type);
                raw.setOriginType("outer");
                var source = TapInsertRecordEvent.create().table("orders").after(Map.of("n", raw));
                var row = TapEventCodec.decodeChange(source, new TapCodecsRegistry(), Map.of());
                writer.write(List.of(row)).toCompletableFuture().get(5, TimeUnit.SECONDS);
            }
        }
        var expected = List.<Object>of(new BigDecimal(wide), 9007199254740993L, new BigDecimal(wide), (short) 7, zone,
                zone.toOffsetDateTime(), zone.toLocalDateTime(), Map.of("items", List.of(7, new BigDecimal(wide))));
        // A registered outer codec sees a PDK array until the child conversion runs.
        assertThat(observed).hasSize(expected.size());
        assertThat(observed.subList(0, 7)).containsExactlyElementsOf(expected.subList(0, 7));
        assertThat(((Map<?, ?>) observed.getLast()).get("items")).isInstanceOfSatisfying(TapArrayValue.class,
                array -> assertThat(array.getValue()).isEqualTo(List.of(7, new BigDecimal(wide))));
        assertThat(writes).extracting(event -> ((TapInsertRecordEvent) event).getAfter().get("n"))
                .containsExactlyElementsOf(expected);
    }

    @Test
    void exactRetainedRawIntegerReachesTheWriterAsDecimal(@TempDir Path directory) throws Exception {
        var wide = BigInteger.TEN.pow(38);
        var legacy = new io.tapstate.core.event.ConvertedValue(wide, "numeric");
        var row = Map.<String, Object>of("n", retainedRaw(wide), "legacy", legacy,
                "array", new io.tapstate.core.event.ConvertedValue(List.of(Map.of("n", wide)), "array"),
                "nested", List.of(retainedRaw(wide), legacy));
        try (var writer = writer(directory)) {
            writer.write(List.of(Envelope.insert(1L, "orders", row, null))).toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
        assertThat(((TapInsertRecordEvent) writes.getFirst()).getAfter())
                .containsEntry("n", new BigDecimal(wide)).containsEntry("legacy", new BigDecimal(wide))
                .containsEntry("array", List.of(Map.of("n", new BigDecimal(wide))))
                .containsEntry("nested", List.of(new BigDecimal(wide), new BigDecimal(wide)));
    }

    @Test
    void nestedContainerBoxesVisitRegisteredNumbersOnce(@TempDir Path directory) throws Exception {
        var calls = new ArrayList<Number>();
        var source = new TapCodecsRegistry().registerToTapValue(DriverNumber.class, (value, type) -> {
            var n = ((DriverNumber) value).value();
            calls.add(n);
            return TapNumberValue.ofNumber(n);
        });
        var wide = BigInteger.TEN.pow(38);
        var bad = BigInteger.TEN.pow(34).add(BigInteger.ONE);
        try (var writer = writer(directory)) {
            for (boolean snapshot : List.of(true, false)) {
                for (Number number : List.of(wide, bad, new BigDecimal(bad))) {
                    var inner = new TapRawValue(List.of(new DriverNumber(number)));
                    inner.setOriginType("inner");
                    var outer = new TapRawValue(inner);
                    outer.setOriginType("outer");
                    var input = TapInsertRecordEvent.create().table("orders").after(Map.of("n", outer));
                    java.util.function.Supplier<Envelope> decode = () -> snapshot
                            ? TapEventCodec.decodeSnapshotRow(input, source, Map.of())
                            : TapEventCodec.decodeChange(input, source, Map.of());
                    calls.clear();
                    if (number.equals(wide)) {
                        var event = decode.get();
                        var box = (io.tapstate.core.event.ConvertedValue) event.after().get("n");
                        assertThat(box.originType()).isEqualTo("outer");
                        assertThat(((io.tapstate.core.event.ConvertedValue) box.value()).originType()).isEqualTo("inner");
                        writer.write(List.of(event)).toCompletableFuture().get(5, TimeUnit.SECONDS);
                        assertThat(((TapInsertRecordEvent) writes.getLast()).getAfter())
                                .containsOnly(Map.entry("n", List.of(new BigDecimal(wide))));
                    } else {
                        assertThatThrownBy(decode::get).isInstanceOfSatisfying(TapstateException.class, failure -> {
                            assertThat(failure.code()).isEqualTo(number instanceof BigInteger
                                    ? RowValueError.INTEGER_NOT_EXACT : RowValueError.DECIMAL_NOT_EXACT);
                            assertThat(failure.args()).containsExactly(Map.entry("targetType", "Decimal128"));
                            assertThat(failure.getMessage()).doesNotContain(number.toString());
                        });
                    }
                    assertThat(calls).containsExactly(number);
                    assertThat(inner.getValue()).isEqualTo(List.of(new DriverNumber(number)));
                }
            }
        }
        assertThat(writes).hasSize(2);
    }

    @Test
    void registeredNumbersInRawContainersReachTheWriter(@TempDir Path directory) throws Exception {
        var source = new TapCodecsRegistry().registerToTapValue(DriverNumber.class,
                (value, type) -> TapNumberValue.ofNumber(((DriverNumber) value).value()));
        var wide = BigInteger.TEN.pow(38);
        var value = new DriverNumber(wide);
        var map = new TapRawValue(Map.of("n", value));
        map.setOriginType("driver");
        var typedMap = new TapMapValue(Map.of("n", value));
        typedMap.setOriginType("typed-map");
        var typedList = new TapArrayValue(List.of(value));
        typedList.setOriginType("typed-list");
        var input = TapInsertRecordEvent.create().table("orders").after(Map.of(
                "map", map, "list", new TapRawValue(List.of(value)),
                "typedMap", typedMap, "typedList", typedList,
                "mixed", new TapRawValue(List.of(Map.of("array", new DriverNumber[] {value})))));
        var event = TapEventCodec.decodeChange(input, source, Map.of());
        try (var writer = writer(directory)) {
            writer.write(List.of(event)).toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
        var output = ((TapInsertRecordEvent) writes.getFirst()).getAfter();
        assertThat(output).containsEntry("map", Map.of("n", new BigDecimal(wide)))
                .containsEntry("list", List.of(new BigDecimal(wide)))
                .containsEntry("typedMap", Map.of("n", new BigDecimal(wide)))
                .containsEntry("typedList", List.of(new BigDecimal(wide)));
        assertThat(((io.tapstate.core.event.ConvertedValue) event.after().get("typedMap")).originType()).isEqualTo("typed-map");
        assertThat(((io.tapstate.core.event.ConvertedValue) event.after().get("typedList")).originType()).isEqualTo("typed-list");
        var nested = (Map<?, ?>) ((List<?>) output.get("mixed")).getFirst();
        assertThat((Object[]) nested.get("array")).containsExactly(new BigDecimal(wide));
        assertThat(((io.tapstate.core.event.ConvertedValue) event.after().get("map")).originType()).isEqualTo("driver");
    }
}
