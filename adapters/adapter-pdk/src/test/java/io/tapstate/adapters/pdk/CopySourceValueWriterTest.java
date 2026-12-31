package io.tapstate.adapters.pdk;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.type.TapArray;
import io.tapdata.entity.schema.type.TapMap;
import io.tapdata.entity.schema.type.TapRaw;
import io.tapdata.entity.schema.type.TapType;
import io.tapdata.entity.schema.value.TapArrayValue;
import io.tapdata.entity.schema.value.TapDoubleValue;
import io.tapdata.entity.schema.value.TapFloatValue;
import io.tapdata.entity.schema.value.TapMapValue;
import io.tapdata.entity.schema.value.TapNumberValue;
import io.tapdata.entity.schema.value.TapRawValue;
import io.tapdata.entity.schema.value.TapStringValue;
import io.tapdata.entity.schema.value.TapValue;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ConvertedValue;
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class CopySourceValueWriterTest {
    private final List<TapRecordEvent> writes = new ArrayList<>();

    private static TapCodecsRegistry numberCodecs() {
        return new TapCodecsRegistry().registerToTapValue(DriverNumber.class,
                (value, type) -> TapNumberValue.ofNumber(((DriverNumber) value).value()));
    }

    private static TapInsertRecordEvent order(Map<String, Object> fields) {
        return TapInsertRecordEvent.create().table("orders").after(fields);
    }

    private static Envelope decode(boolean snapshot, TapEvent event, TapCodecsRegistry source) {
        return snapshot ? TapEventCodec.decodeSnapshotRow(event, source, Map.of())
                : TapEventCodec.decodeChange(event, source, Map.of());
    }

    private static void write(PdkSinkWriter writer, Envelope... events) throws Exception {
        writer.write(List.of(events)).toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    private Map<String, Object> lastInsert() {
        return ((TapInsertRecordEvent) writes.getLast()).getAfter();
    }

    private static void assertRejectedNumber(Number number, ThrowingCallable action) {
        assertThatThrownBy(action).isInstanceOfSatisfying(TapstateException.class, failure -> {
            assertThat(failure.code()).isEqualTo(number instanceof BigInteger
                    ? RowValueError.INTEGER_NOT_EXACT : RowValueError.DECIMAL_NOT_EXACT);
            assertThat(failure.args()).containsExactly(Map.entry("targetType", "Decimal128"));
            assertThat(failure.getMessage()).doesNotContain(number.toString());
        });
    }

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
                    var input = order(Map.of("n", value));
                    assertRejectedNumber(invalid, () -> write(writer, decode(snapshot, input, source)));
                }
            }
            assertThat(seen).isEmpty();
            assertThat(writes).isEmpty();
            var exact = BigInteger.TEN.pow(19);
            var input = order(Map.of("n", exact));
            write(writer, TapEventCodec.decodeChange(input, source, Map.of()));
            assertThat(seen).containsExactly(exact);
            assertThat(((TapInsertRecordEvent) writes.getFirst()).getAfter().get("n"))
                    .isInstanceOfSatisfying(BigDecimal.class, value ->
                            assertThat(value).isEqualByComparingTo(new BigDecimal(exact)));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void sharedNumericResultRetainsEachSourceOccurrence(boolean reverse, @TempDir Path directory) throws Exception {
        long low = 9007199254740992L;
        var shared = new TapNumberValue((double) low);
        var calls = new ArrayList<Object>();
        var source = new TapCodecsRegistry().registerToTapValue(Long.class, (raw, field) -> {
            calls.add(raw);
            return shared;
        });
        var row = new LinkedHashMap<String, Object>();
        long first = reverse ? low + 1 : low;
        long second = reverse ? low : low + 1;
        row.put("first", first);
        row.put("second", second);
        row.put("nested", List.of(second, first));
        try (var writer = writer(directory)) {
            for (boolean snapshot : List.of(true, false)) {
                calls.clear();
                var input = order(row);
                write(writer, decode(snapshot, input, source));
                assertThat(lastInsert()).isEqualTo(row);
                assertThat(calls).containsExactly(first, second, second, first);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void traversingABoxedPayloadDoesNotClaimItsArrayCodec(boolean first, @TempDir Path directory) throws Exception {
        var calls = new ArrayList<Object>();
        var source = new TapCodecsRegistry().registerToTapValue(DriverNumber[].class, (raw, field) -> {
            calls.add(raw);
            return TapNumberValue.ofNumber(42L);
        });
        var array = new DriverNumber[0];
        var values = new LinkedHashMap<String, Object>();
        if (first) values.put("boxed", new TapRawValue(array));
        values.put("direct", array);
        values.put("again", array);
        if (!first) values.put("boxed", new TapRawValue(array));
        try (var writer = writer(directory)) {
            for (boolean snapshot : List.of(true, false)) {
                calls.clear();
                var input = order(values);
                write(writer, decode(snapshot, input, source));
                var result = lastInsert();
                assertThat(result).containsEntry("direct", 42L).containsEntry("again", 42L);
                assertThat((Object[]) result.get("boxed")).isEmpty();
                assertThat(calls).containsExactly((Object) array);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({
            "true,true,list", "true,false,list", "false,true,list", "false,false,list",
            "true,true,nested", "true,false,nested", "false,true,nested", "false,false,nested",
            "true,true,map", "true,false,map", "false,true,map", "false,false,map",
            "true,true,array", "true,false,array", "false,true,array", "false,false,array",
            "true,true,wrapped", "true,false,wrapped", "false,true,wrapped", "false,false,wrapped",
            "true,true,sibling", "true,false,sibling", "false,true,sibling", "false,false,sibling",
            "true,true,sibling-nested", "true,false,sibling-nested", "false,true,sibling-nested", "false,false,sibling-nested",
            "true,true,sibling-map", "true,false,sibling-map", "false,true,sibling-map", "false,false,sibling-map",
            "true,true,sibling-array", "true,false,sibling-array", "false,true,sibling-array", "false,false,sibling-array",
            "true,true,empty", "true,false,empty", "false,true,empty", "false,false,empty"})
    void convertedChildrenFollowTheEffectivePayload(boolean first, boolean invalid, String kind,
            @TempDir Path directory) throws Exception {
        try (var writer = writer(directory)) {
            for (boolean snapshot : List.of(true, false)) {
                var number = invalid ? BigInteger.TEN.pow(34).add(BigInteger.ONE) : BigInteger.TEN.pow(38);
                var list = new ArrayList<Object>();
                list.add(new DriverNumber(1L));
                var map = new LinkedHashMap<String, Object>(Map.of("a", list.getFirst()));
                var array = new Object[]{list.getFirst(), null};
                boolean unrelated = kind.startsWith("sibling");
                String shape = kind.replace("sibling-", "");
                boolean empty = kind.equals("empty");
                if (empty) list.clear();
                boolean wrapped = kind.equals("wrapped");
                var box = new TapRawValue(switch (shape) {
                    case "nested" -> List.of(list);
                    case "map" -> List.of(map);
                    case "array" -> List.of((Object) array);
                    default -> list;
                });
                var parent = new DriverMap();
                if (wrapped) parent.put("child", box);
                var values = new LinkedHashMap<String, Object>();
                if (first) values.put("shared", box);
                values.put("parent", parent);
                if (!first) values.put("shared", box);
                var calls = new ArrayList<Object>();
                var source = new TapCodecsRegistry().registerToTapValue(DriverMap.class, (raw, field) -> {
                    switch (shape) {
                        case "map" -> map.put("b", new DriverNumber(number));
                        case "array" -> array[1] = new DriverNumber(number);
                        default -> list.add(new DriverNumber(number));
                    }
                    if (empty || unrelated) return new TapRawValue("unrelated");
                    return wrapped ? new TapMapValue((DriverMap) raw) : new TapRawValue(box.getValue());
                }).registerToTapValue(DriverNumber.class, (raw, field) -> {
                    var n = ((DriverNumber) raw).value();
                    calls.add(n);
                    return TapNumberValue.ofNumber(n);
                });
                var input = order(values);
                Supplier<Envelope> read = () -> decode(snapshot, input, source);
                if (invalid) {
                    assertRejectedNumber(number, read::get);
                } else {
                    write(writer, read.get());
                    var numbers = List.of(1L, new BigDecimal(number));
                    Object expected = switch (shape) {
                        case "empty" -> List.of(new BigDecimal(number));
                        case "nested" -> List.of(numbers);
                        case "map" -> List.of(Map.of("a", 1L, "b", new BigDecimal(number)));
                        case "array" -> List.of((Object) numbers.toArray());
                        default -> numbers;
                    };
                    var after = lastInsert();
                    assertThat(after.get("shared")).usingRecursiveComparison().isEqualTo(expected);
                    Object other = empty || unrelated ? "unrelated" : expected;
                    assertThat(after.get("parent")).usingRecursiveComparison().isEqualTo(wrapped ? Map.of("child", expected) : other);
                }
                if (empty) {
                    assertThat(calls).containsExactly(number);
                    assertThat(list).containsExactly(new DriverNumber(number));
                    continue;
                }
                assertThat(calls).containsExactly(1L, number);
                switch (shape) {
                    case "map" -> assertThat(map).containsOnly(Map.entry("a", new DriverNumber(1L)), Map.entry("b", new DriverNumber(number)));
                    case "array" -> assertThat(array).containsExactly(new DriverNumber(1L), new DriverNumber(number));
                    default -> assertThat(list).containsExactly(new DriverNumber(1L), new DriverNumber(number));
                }
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"false,plain", "true,plain", "false,nested", "true,nested",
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
                var input = order(Map.of("data", value));
                Supplier<Envelope> read = () -> decode(snapshot, input, source);
                if (invalid) {
                    assertRejectedNumber(number, read::get);
                } else {
                    write(writer, read.get());
                    assertThat(lastInsert())
                            .containsEntry("data", List.of(new BigDecimal(number)));
                }
                assertThat(calls).containsExactly(member);
                assertThat(box.getValue()).isNull();
                assertThat(box.getOriginValue()).isEqualTo(List.of(member));
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"map,false", "map,true", "list,false", "list,true", "array,false", "array,true",
            "rename,false", "rename,true"})
    @SuppressWarnings("unchecked")
    void updatesToTheSourceOrItsConvertedPayloadAreDelivered(String kind, boolean editCopy,
            @TempDir Path directory) throws Exception {
        try (var writer = writer(directory)) {
            for (boolean snapshot : List.of(true, false)) {
                var a = new DriverNumber(1L);
                var b = new DriverNumber(2L);
                Object payload = switch (kind) {
                    case "map", "rename" -> new LinkedHashMap<>(Map.of("a", a));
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
                var input = order(Map.of("v", parent));
                write(writer, decode(snapshot, input, source));
                Object output = lastInsert().get("v");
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

    @ParameterizedTest
    @CsvSource({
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
                var values = new LinkedHashMap<String, Object>();
                long n = mutable ? 1L : 9007199254740993L;
                if (first) values.put("n", n);
                values.put("other", mutable ? 2L : box);
                if (!first) values.put("n", n);
                var input = order(values);
                write(writer, decode(snapshot, input, source));
                Object other = mutable ? (Object) 2L : 9007199254740992d;
                assertThat(lastInsert())
                        .containsOnly(Map.entry("n", n), Map.entry("other", other));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void nestedNumbersAreCapturedWhenEachSourceCodecReturns(boolean snapshot, @TempDir Path directory) throws Exception {
        var number = new TapNumberValue();
        var calls = new ArrayList<Long>();
        var source = new TapCodecsRegistry().registerToTapValue(Long.class, (raw, field) -> {
            calls.add((Long) raw);
            number.setNumberValue((Long) raw);
            return new TapRawValue(number);
        });
        var row = new LinkedHashMap<String, Object>();
        row.put("a", 1L);
        row.put("b", 2L);
        try (var writer = writer(directory)) {
            write(writer, decode(snapshot, order(row), source));
            assertThat(lastInsert()).isEqualTo(row);
            assertThat(calls).containsExactly(1L, 2L);
        }
    }

    @ParameterizedTest
    @CsvSource({"true,true", "true,false", "false,true", "false,false"})
    void aConvertedChildCanSwitchToANewFallback(boolean snapshot, boolean invalid, @TempDir Path directory)
            throws Exception {
        var number = invalid ? BigInteger.TEN.pow(34).add(BigInteger.ONE) : BigInteger.TEN.pow(38);
        var calls = new ArrayList<Object>();
        var source = new TapCodecsRegistry().registerToTapValue(DriverGroup.class, (raw, field) -> {
            calls.add("group");
            return new TapRawValue(List.of());
        }).registerToTapValue(DriverMap.class, (raw, field) -> {
            calls.add("parent");
            var child = (TapRawValue) ((DriverMap) raw).get("child");
            child.setValue(null);
            child.setOriginValue(List.of(new DriverNumber(number)));
            return new TapMapValue((DriverMap) raw);
        }).registerToTapValue(DriverNumber.class, (raw, field) -> {
            calls.add(((DriverNumber) raw).value());
            return TapNumberValue.ofNumber(((DriverNumber) raw).value());
        });
        var map = new DriverMap();
        var original = new DriverGroup(1L);
        map.put("child", original);
        var event = order(Map.of("v", map));
        try (var writer = writer(directory)) {
            if (invalid) {
                assertRejectedNumber(number, () -> decode(snapshot, event, source));
                assertThat(writes).isEmpty();
            } else {
                write(writer, decode(snapshot, event, source));
                assertThat(lastInsert()).containsEntry("v", Map.of("child", List.of(new BigDecimal(number))));
            }
            assertThat(map.get("child")).isSameAs(original);
            assertThat(calls).containsExactly("group", "parent", number);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void nestedDoubleViewsKeepTheOriginalSourceOccurrence(boolean snapshot, @TempDir Path directory) throws Exception {
        var calls = new ArrayList<Long>();
        var source = new TapCodecsRegistry().registerToTapValue(Long.class, (raw, field) -> {
            var n = (Long) raw;
            calls.add(n);
            var view = new TapNumberValue(n == 3L ? 6d : n.doubleValue());
            return new TapRawValue(n == 9007199254740992L ? new TapRawValue(view) : view);
        });
        var numbers = List.of(9007199254740992L, 9007199254740993L, 3L);
        try (var writer = writer(directory)) {
            write(writer, decode(snapshot, order(Map.of("numbers", numbers)), source));
            assertThat(lastInsert()).containsEntry("numbers", List.of(numbers.getFirst(), numbers.get(1), 6d));
            assertThat(calls).containsExactlyElementsOf(numbers);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aReusedRawBoxCanReturnTheInputItself(boolean snapshot, @TempDir Path directory) throws Exception {
        var box = new TapRawValue();
        var calls = new ArrayList<Object>();
        var source = new TapCodecsRegistry().registerToTapValue(Long.class, (raw, field) -> {
            calls.add(raw);
            box.setValue(raw);
            return box;
        });
        var row = new LinkedHashMap<String, Object>();
        row.put("a", 1L);
        row.put("b", 2L);
        try (var writer = writer(directory)) {
            write(writer, decode(snapshot, order(row), source));
            assertThat(calls).containsExactly(1L, 2L);
            assertThat(lastInsert()).containsOnly(Map.entry("a", 1L), Map.entry("b", 2L));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void decliningArrayReusesMembersReachedThroughABox(boolean boxedFirst, @TempDir Path directory) throws Exception {
        try (var writer = writer(directory)) {
            for (boolean snapshot : List.of(true, false)) {
                var calls = new ArrayList<Object>();
                var shared = new DriverNumber[]{new DriverNumber(1L)};
                var source = new TapCodecsRegistry().registerToTapValue(DriverNumber.class, (raw, field) -> {
                    calls.add(raw);
                    return TapNumberValue.ofNumber(((DriverNumber) raw).value());
                }).registerToTapValue(DriverNumber[].class, (raw, field) -> {
                    assertThat(raw).isSameAs(shared);
                    calls.add("array");
                    return new TapStringValue(null);
                });
                var row = new LinkedHashMap<String, Object>();
                if (boxedFirst) row.put("boxed", new TapRawValue(shared));
                row.put("bare", shared);
                if (!boxedFirst) row.put("boxed", new TapRawValue(shared));
                write(writer, decode(snapshot, order(row), source));
                for (var field : row.keySet()) assertThat((Object[]) lastInsert().get(field)).containsExactly(1L);
                assertThat(calls).containsExactlyInAnyOrder(shared[0], "array");
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"true,true,false", "true,false,false", "false,true,false", "false,false,false",
            "true,true,true", "true,false,true", "false,true,true", "false,false,true"})
    void reusedRawNumberKeepsEachResult(boolean snapshot, boolean invalid, boolean nested, @TempDir Path directory)
            throws Exception {
        Number first = invalid ? BigInteger.TEN.pow(34).add(BigInteger.ONE) : 1L;
        var box = new TapRawValue();
        var calls = new ArrayList<Number>();
        var source = new TapCodecsRegistry().registerToTapValue(DriverNumber.class, (raw, field) -> {
            var number = ((DriverNumber) raw).value();
            calls.add(number);
            box.setValue(number);
            return nested ? new TapRawValue(box) : box;
        });
        var row = new LinkedHashMap<String, Object>();
        row.put("a", new DriverNumber(first));
        row.put("b", new DriverNumber(2L));
        try (var writer = writer(directory)) {
            if (invalid) {
                assertRejectedNumber(first, () -> decode(snapshot, order(row), source));
                assertThat(writes).isEmpty();
            } else {
                write(writer, decode(snapshot, order(row), source));
                assertThat(lastInsert()).containsOnly(Map.entry("a", 1L), Map.entry("b", 2L));
                assertThat(calls).containsExactly(1L, 2L);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"true,true,true", "true,false,true", "false,true,true", "false,false,true",
            "true,true,false", "true,false,false", "false,true,false", "false,false,false"})
    void sharedMembersAreConvertedOnceInEitherOrder(boolean boxedFirst, boolean custom, boolean map, @TempDir Path directory)
            throws Exception {
        try (var writer = writer(directory)) {
            for (boolean snapshot : List.of(true, false)) {
                var calls = new ArrayList<Object>();
                var source = new TapCodecsRegistry().registerToTapValue(DriverNumber.class, (raw, field) -> {
                    calls.add(raw);
                    return TapNumberValue.ofNumber(((DriverNumber) raw).value());
                });
                var item = new DriverNumber(1L);
                var list = custom ? new DriverList() : new ArrayList<Object>();
                list.add(item);
                var entries = custom ? new DriverMap() : new LinkedHashMap<String, Object>();
                entries.put("key", item);
                Object shared = map ? entries : list;
                if (custom) source.registerToTapValue(shared.getClass(), (raw, type) -> {
                    assertThat(raw).isSameAs(shared);
                    calls.add("container");
                    return new TapRawValue(raw);
                });
                var row = new LinkedHashMap<String, Object>();
                if (boxedFirst) row.put("boxed", new TapRawValue(shared));
                row.put("bare", shared);
                if (!boxedFirst) row.put("boxed", new TapRawValue(shared));
                write(writer, decode(snapshot, order(row), source));
                Object expected = map ? Map.of("key", 1L) : List.of(1L);
                assertThat(lastInsert()).containsOnly(Map.entry("bare", expected), Map.entry("boxed", expected));
                if (custom) assertThat(calls).containsExactly(item, "container");
                else assertThat(calls).containsExactly(item);
                if (map) assertThat(entries).containsOnly(Map.entry("key", item));
                else assertThat(list).containsExactly(item);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"array,true", "array,false", "map,true", "map,false", "list,true", "list,false",
            "origin,true", "origin,false", "copy,true", "copy,false",
            "fallback,true", "fallback,false", "append,true", "append,false",
            "wrapper,true", "wrapper,false", "arrayOrigin,true", "arrayOrigin,false",
            "listBox,true", "listBox,false", "mapBox,true", "mapBox,false", "arrayBox,true", "arrayBox,false",
            "listOrigin,true", "listOrigin,false", "mapOrigin,true", "mapOrigin,false"})
    void changedSourcesReachTheCallbackWithoutReturningTheEditedValue(String kind, boolean exact,
            @TempDir Path directory) throws Exception {
        var number = exact ? BigInteger.TEN.pow(38) : BigInteger.TEN.pow(34).add(BigInteger.ONE);
        try (var writer = writer(directory)) {
            for (boolean snapshot : List.of(true, false)) {
                var calls = new ArrayList<Object>();
                var replacement = new DriverNumber(number);
                var first = new DriverNumber(1L);
                var array = new DriverNumber[]{first};
                var map = new LinkedHashMap<String, Object>();
                var list = new ArrayList<Object>();
                var empty = new TapRawValue(List.of());
                var boxed = new TapRawValue(List.of(first));
                boxed.setOriginValue(List.of(replacement));
                var parent = new DriverMap();
                var fields = new LinkedHashMap<String, Object>();
                switch (kind) {
                    case "array" -> fields.put("data", array);
                    case "map" -> fields.put("data", map);
                    case "list" -> fields.put("data", list);
                    case "origin" -> fields.put("data", new DriverGroup(1L));
                    case "copy" -> parent.put("child", boxed);
                    case "wrapper" -> fields.put("data", boxed);
                    case "listBox" -> fields.put("data", List.of(boxed));
                    case "mapBox" -> fields.put("data", Map.of("n", boxed));
                    case "arrayBox" -> fields.put("data", new Object[]{boxed});
                    case "fallback", "arrayOrigin", "listOrigin", "mapOrigin" -> {
                        empty.setValue(null);
                        empty.setOriginValue(List.of(first));
                        fields.put("data", switch (kind) {
                            case "arrayOrigin" -> new Object[]{empty};
                            case "listOrigin" -> List.of(empty);
                            case "mapOrigin" -> Map.of("n", empty);
                            default -> empty;
                        });
                    }
                    case "append" -> {
                        var holder = new DriverMap();
                        holder.put("child", List.of(first));
                        fields.put("data", holder);
                    }
                }
                var retained = new ArrayList<List<Object>>();
                fields.put("parent", parent);
                var source = new TapCodecsRegistry().registerToTapValue(DriverNumber.class, (raw, field) -> {
                    var n = ((DriverNumber) raw).value();
                    calls.add(n);
                    return TapNumberValue.ofNumber(n);
                }).registerToTapValue(DriverNumber[].class, (raw, field) -> {
                    calls.add("array");
                    return new TapStringValue(null);
                }).registerToTapValue(DriverGroup.class, (raw, field) -> empty)
                        .registerToTapValue(DriverMap.class, (raw, field) -> {
                            if (kind.equals("append") && raw != parent) {
                                @SuppressWarnings("unchecked")
                                var child = (List<Object>) ((TapArrayValue) ((DriverMap) raw).get("child")).getValue();
                                retained.add(child);
                                return new TapRawValue(child);
                            }
                            calls.add("parent");
                            switch (kind) {
                                case "wrapper", "listBox", "mapBox", "arrayBox" -> boxed.setValue(List.of(replacement));
                                case "fallback", "arrayOrigin", "listOrigin", "mapOrigin" ->
                                        empty.setOriginValue(List.of(replacement));
                                case "append" -> retained.getFirst().add(replacement);
                                case "array" -> array[0] = replacement;
                                case "map" -> map.put("n", replacement);
                                case "list" -> list.add(replacement);
                                case "origin" -> {
                                    empty.setValue(null);
                                    empty.setOriginValue(List.of(replacement));
                                }
                                case "copy" -> {
                                    ((TapRawValue) ((DriverMap) raw).get("child")).setValue(null);
                                    return new TapMapValue((DriverMap) raw);
                                }
                            }
                            return new TapRawValue("other");
                        });
                var input = order(fields);
                if (!exact) {
                    assertRejectedNumber(number, () -> decode(snapshot, input, source));
                    assertThat(writes).isEmpty();
                } else {
                    write(writer, decode(snapshot, input, source));
                    var decimal = new BigDecimal(number);
                    var after = lastInsert();
                    if (kind.equals("copy")) {
                        assertThat(after).containsOnly(Map.entry("parent", Map.of("child", List.of(decimal))));
                    } else {
                        Object expected = switch (kind) {
                            case "append" -> List.of(1L, decimal);
                            case "array" -> new Object[]{decimal};
                            case "arrayBox", "arrayOrigin" -> new Object[]{List.of(decimal)};
                            case "listBox", "listOrigin" -> List.of(List.of(decimal));
                            case "mapBox", "mapOrigin" -> Map.of("n", List.of(decimal));
                            case "map" -> Map.of("n", decimal);
                            default -> List.of(decimal);
                        };
                        assertThat(after.get("data")).usingRecursiveComparison().isEqualTo(expected);
                        assertThat(after).containsEntry("parent", "other");
                    }
                }
                var expectedCalls = switch (kind) {
                    case "copy", "fallback", "wrapper", "arrayOrigin", "append", "listBox", "mapBox",
                            "arrayBox", "listOrigin", "mapOrigin" -> List.of(1L, "parent", number);
                    case "array" -> List.of("array", 1L, "parent", number);
                    default -> List.of("parent", number);
                };
                assertThat(calls).containsExactlyElementsOf(expectedCalls);
                if (kind.equals("copy")) {
                    assertThat(parent.get("child")).isSameAs(boxed);
                    assertThat(boxed.getValue()).isEqualTo(List.of(first));
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void repeatedDriverContainerKeepsItsReverseCodec(boolean snapshot, @TempDir Path directory) throws Exception {
        var list = new DriverList();
        var item = new DriverNumber(1L);
        list.add(item);
        var calls = new ArrayList<Object>();
        var source = numberCodecs().registerToTapValue(DriverList.class, (raw, field) -> {
            calls.add(raw);
            return new TapRawValue(raw);
        });
        try (var writer = writer(directory, target ->
                target.registerFromTapValue(TapRawValue.class, raw -> "raw"))) {
            var row = new LinkedHashMap<String, Object>();
            row.put("first", list);
            row.put("second", list);
            row.put("plain", List.of(1L));
            write(writer, decode(snapshot, order(row), source));
            assertThat(lastInsert()).containsOnly(Map.entry("first", "raw"), Map.entry("second", "raw"),
                    Map.entry("plain", List.of(1L)));
            assertThat(calls).containsExactly(list);
            assertThat(list).containsExactly(item);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void forwardedNumberKeepsItsSource(boolean snapshot, @TempDir Path directory) throws Exception {
        var source = new TapCodecsRegistry().registerToTapValue(Long.class,
                (raw, field) -> new TapNumberValue(((Long) raw).doubleValue()))
                .registerToTapValue(DriverMap.class, (raw, field) -> (TapNumberValue) ((DriverMap) raw).get("n"));
        var map = new DriverMap();
        map.put("n", 9007199254740993L);
        try (var writer = writer(directory)) {
            write(writer, decode(snapshot, order(Map.of("parent", map, "direct", map.get("n"))), source));
            assertThat(lastInsert()).containsOnly(Map.entry("parent", 9007199254740993L),
                    Map.entry("direct", 9007199254740993L));
            assertThat(map.get("n")).isEqualTo(9007199254740993L);
        }
    }

    @ParameterizedTest
    @CsvSource({"true,true", "true,false", "false,true", "false,false"})
    void inPlaceConversionTracksTheFallbackBox(boolean snapshot, boolean exact, @TempDir Path directory)
            throws Exception {
        var replacement = exact ? BigInteger.TEN.pow(38) : BigInteger.TEN.pow(34).add(BigInteger.ONE);
        var box = new TapRawValue();
        box.setOriginValue(List.of(new DriverNumber(1L)));
        var map = new DriverMap();
        map.put("n", box);
        var row = new LinkedHashMap<String, Object>();
        row.put("data", map);
        row.put("later", new DriverGroup(1L));
        var source = numberCodecs().registerToTapValue(DriverMap.class, (raw, field) -> new TapMapValue((DriverMap) raw))
                .registerToTapValue(DriverGroup.class, (raw, field) -> {
                    box.setOriginValue(List.of(new DriverNumber(replacement)));
                    return new TapRawValue("other");
                });
        try (var writer = writer(directory)) {
            if (exact) {
                write(writer, decode(snapshot, order(row), source));
                assertThat(lastInsert()).containsEntry("data", Map.of("n", List.of(new BigDecimal(replacement))));
            } else {
                assertRejectedNumber(replacement, () -> decode(snapshot, order(row), source));
                assertThat(writes).isEmpty();
            }
            assertThat(map.get("n")).isSameAs(box);
        }
    }

    @ParameterizedTest
    @CsvSource({"true,true", "true,false", "false,true", "false,false"})
    void changedFallbackCannotRewriteAnIndependentIdentifier(boolean snapshot, boolean reverse, @TempDir Path directory)
            throws Exception {
        var id = BigInteger.TEN.pow(38);
        var next = BigInteger.TEN.pow(39);
        var box = new TapRawValue();
        box.setOriginValue(id);
        var map = new DriverMap();
        map.put("n", box);
        var other = new TapRawValue();
        other.setOriginValue(id);
        var list = new DriverList();
        list.add(other);
        list.add(box);
        var row = new LinkedHashMap<String, Object>();
        row.put("data", map);
        row.put("list", list);
        row.put("id", id);
        if (reverse) row = new LinkedHashMap<>(row.reversed());
        row.put("later", new DriverGroup(1L));
        var source = numberCodecs().registerToTapValue(DriverMap.class, (raw, field) -> new TapMapValue((DriverMap) raw))
                .registerToTapValue(DriverList.class, (raw, field) -> new TapRawValue(raw))
                .registerToTapValue(DriverGroup.class, (raw, field) -> {
                    box.setOriginValue(next);
                    return new TapRawValue("other");
                });
        try (var writer = writer(directory)) {
            write(writer, decode(snapshot, order(row), source));
            assertThat(lastInsert()).containsEntry("data", Map.of("n", new BigDecimal(next)))
                    .containsEntry("id", new BigDecimal(id))
                    .containsEntry("list", List.of(new BigDecimal(id), new BigDecimal(next)));
            assertThat(list.get(0)).isSameAs(other);
            assertThat(list.get(1)).isSameAs(box);
            assertThat(map.get("n")).isSameAs(box);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void reusedRawClockKeepsEachOffset(boolean snapshot, @TempDir Path directory) throws Exception {
        var first = ZonedDateTime.parse("2026-11-01T01:30:12.123456789-04:00[America/New_York]");
        var second = first.withLaterOffsetAtOverlap();
        var times = List.of(new DriverClock(first), new DriverClock(second));
        var box = new TapRawValue();
        var source = new TapCodecsRegistry().registerToTapValue(DriverClock.class, (value, type) -> {
            box.setValue(((DriverClock) value).value());
            return box;
        });
        try (var writer = writer(directory, target -> target.registerFromTapValue(TapRawValue.class,
                raw -> new DriverClock(raw.getValue())))) {
            write(writer, decode(snapshot, order(Map.of("times", times)), source));
            assertThat(lastInsert()).containsEntry("times", times);
            assertThat(box.getValue()).isEqualTo(second);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void sharedRawClockCanWrapTheInputDirectly(boolean snapshot, @TempDir Path directory) throws Exception {
        var first = ZonedDateTime.parse("2026-11-01T01:30:12.123456789-04:00[America/New_York]");
        var times = List.of(first, first.withLaterOffsetAtOverlap());
        var box = new TapRawValue();
        var source = new TapCodecsRegistry().registerToTapValue(ZonedDateTime.class, (value, type) -> {
            box.setValue(value);
            return box;
        });
        try (var writer = writer(directory, target -> target.registerFromTapValue(TapRawValue.class,
                raw -> new DriverClock(raw.getValue())))) {
            write(writer, decode(snapshot, order(Map.of("times", times)), source));
            assertThat(lastInsert()).containsEntry("times", times.stream().map(DriverClock::new).toList());
            assertThat(box.getValue()).isSameAs(times.getLast());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void reusedFloatingBoxesObserveOnlyTheLatestEdit(boolean snapshot, @TempDir Path directory) throws Exception {
        var wide = new TapDoubleValue();
        var single = new TapFloatValue();
        var source = new TapCodecsRegistry().registerToTapValue(DriverNumber.class, (value, type) -> {
            var number = ((DriverNumber) value).value();
            if (number instanceof Float f) {
                single.setValue(f.doubleValue());
                return single;
            }
            wide.setValue(number.doubleValue());
            return wide;
        }).registerToTapValue(DriverGroup.class, (raw, field) -> {
            single.setValue(5.25d);
            wide.setValue(7.5d);
            return new TapRawValue("other");
        });
        var row = new LinkedHashMap<String, Object>();
        row.put("items", List.of(1.25d, 2.5f, 3.75d, 4.5f).stream().map(DriverNumber::new).toList());
        row.put("later", new DriverGroup(1L));
        try (var writer = writer(directory)) {
            write(writer, decode(snapshot, order(row), source));
            assertThat(lastInsert()).containsEntry("items", List.of(1.25d, 2.5f, 7.5d, 5.25f));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void copiedArrayForwardsTheOriginalBox(boolean snapshot, @TempDir Path directory) throws Exception {
        var original = BigInteger.TEN.pow(38);
        var box = new TapRawValue();
        box.setOriginValue(original);
        var values = new Object[]{box, original};
        var row = new LinkedHashMap<String, Object>();
        row.put("items", values);
        row.put("later", new DriverGroup(1L));
        var source = new TapCodecsRegistry().registerToTapValue(Object[].class, (raw, field) -> {
            var array = (Object[]) raw;
            return new TapArrayValue(List.of(array[1], array[0]));
        }).registerToTapValue(DriverGroup.class, (raw, field) -> {
            box.setOriginValue(BigInteger.TEN.pow(39));
            return new TapRawValue("other");
        });
        try (var writer = writer(directory)) {
            write(writer, decode(snapshot, order(row), source));
            assertThat(lastInsert()).containsEntry("items", List.of(BigDecimal.TEN.pow(38), BigDecimal.TEN.pow(39)));
            assertThat(values[0]).isSameAs(box);
            assertThat(values[1]).isSameAs(original);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void sharedFloatingBoxesKeepEachValue(boolean snapshot, @TempDir Path directory) throws Exception {
        var doubles = new TapDoubleValue();
        var floats = new TapFloatValue();
        var source = new TapCodecsRegistry().registerToTapValue(DriverNumber.class, (value, type) -> {
            var number = ((DriverNumber) value).value();
            if (number instanceof Float f) {
                floats.setValue(f.doubleValue());
                return floats;
            }
            doubles.setValue(number.doubleValue());
            return doubles;
        });
        var values = List.of(1.25d, 2.5f, 3.75d, 4.5f);
        try (var writer = writer(directory)) {
            write(writer, decode(snapshot, order(Map.of("v", values.stream().map(DriverNumber::new).toList())), source));
            assertThat(lastInsert()).containsEntry("v", values);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aChildCanEditItsOwnContainerDuringRefresh(boolean snapshot, @TempDir Path directory) throws Exception {
        var items = new ArrayList<>(List.of(new DriverNumber(1L)));
        var row = new LinkedHashMap<String, Object>();
        row.put("first", new TapRawValue(items));
        row.put("later", new DriverGroup(1L));
        var calls = new ArrayList<Number>();
        var source = new TapCodecsRegistry().registerToTapValue(DriverGroup.class, (raw, field) -> {
            items.add(new DriverNumber(7L));
            return new TapRawValue("other");
        }).registerToTapValue(DriverNumber.class, (raw, field) -> {
            var n = ((DriverNumber) raw).value();
            calls.add(n);
            if (n.equals(7L)) items.set(0, new DriverNumber(9L));
            return TapNumberValue.ofNumber(n);
        });
        try (var writer = writer(directory)) {
            write(writer, decode(snapshot, order(row), source));
            assertThat(items).containsExactly(new DriverNumber(9L), new DriverNumber(7L));
            assertThat(lastInsert()).containsEntry("first", List.of(9L, 7L));
            assertThat(calls).containsExactly(1L, 7L, 9L);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aChildCanReplaceItsOwnSourceDuringRefresh(boolean snapshot, @TempDir Path directory) throws Exception {
        var first = new TapRawValue(List.of(new DriverNumber(1L)));
        var row = new LinkedHashMap<String, Object>();
        row.put("first", first);
        row.put("later", new DriverGroup(1L));
        var calls = new ArrayList<Number>();
        var source = new TapCodecsRegistry().registerToTapValue(DriverGroup.class, (raw, field) -> {
            first.setValue(List.of(new DriverNumber(7L)));
            return new TapRawValue("other");
        }).registerToTapValue(DriverNumber.class, (raw, field) -> {
            var n = ((DriverNumber) raw).value();
            calls.add(n);
            if (n.equals(7L)) first.setValue(List.of(9L));
            return TapNumberValue.ofNumber(n);
        });
        try (var writer = writer(directory)) {
            write(writer, decode(snapshot, order(row), source));
            assertThat(calls).containsExactly(1L, 7L);
            assertThat(first.getValue()).isEqualTo(List.of(9L));
            assertThat(lastInsert()).containsEntry("first", List.of(9L));
        }
    }

    @ParameterizedTest
    @CsvSource({"true,true,direct", "true,false,direct", "false,true,direct", "false,false,direct",
            "true,true,chain", "true,false,chain", "false,true,chain", "false,false,chain",
            "true,true,fallback", "true,false,fallback", "false,true,fallback", "false,false,fallback",
            "true,true,nested", "true,false,nested", "false,true,nested", "false,false,nested"})
    void aLateChildCanChangeAnEarlierSource(boolean snapshot, boolean reverse, String shape,
            @TempDir Path directory) throws Exception {
        boolean chained = shape.equals("chain");
        boolean nested = shape.equals("nested");
        var first = TapNumberValue.ofNumber(1L);
        var middle = new ArrayList<DriverNumber>();
        var items = new ArrayList<DriverNumber>();
        var row = new LinkedHashMap<String, Object>();
        var outer = new TapRawValue();
        outer.setOriginValue(first);
        row.put("first", switch (shape) {
            case "nested" -> List.of(first);
            case "fallback" -> outer;
            default -> first;
        });
        if (chained) row.put("middle", new TapRawValue(middle));
        row.put("items", new TapRawValue(items));
        if (reverse) row = new LinkedHashMap<>(row.reversed());
        if (nested) row.put("alias", List.of(first));
        row.put("later", new DriverGroup(1L));
        var calls = new ArrayList<Number>();
        var source = new TapCodecsRegistry().registerToTapValue(DriverGroup.class, (raw, field) -> {
            if (nested) first.setNumberValue(5L);
            items.add(new DriverNumber(7L));
            return new TapRawValue("other");
        }).registerToTapValue(DriverNumber.class, (raw, field) -> {
            var n = ((DriverNumber) raw).value();
            calls.add(n);
            if (chained && n.equals(7L)) middle.add(new DriverNumber(8L));
            else first.setNumberValue(9L);
            return TapNumberValue.ofNumber(n);
        });
        try (var writer = writer(directory)) {
            write(writer, decode(snapshot, order(row), source));
            assertThat(calls).isEqualTo(chained ? List.of(7L, 8L) : List.of(7L));
            assertThat(first.numberValue()).isEqualTo(9L);
            assertThat(lastInsert()).containsEntry("first", nested ? List.of(9L) : 9L).containsEntry("items", List.of(7L));
            if (chained) assertThat(lastInsert()).containsEntry("middle", List.of(8L));
            if (nested) assertThat(lastInsert()).containsEntry("alias", List.of(9L));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aChainOfLateChildrenRunsEachCodecOnce(boolean snapshot, @TempDir Path directory) throws Exception {
        var row = new LinkedHashMap<String, Object>();
        var lists = new ArrayList<List<DriverNumber>>();
        for (int i = 0; i < 12; i++) {
            var list = new ArrayList<DriverNumber>();
            lists.add(list);
            row.put("field" + i, new TapRawValue(list));
        }
        row.put("later", new DriverGroup(1L));
        var calls = new ArrayList<Integer>();
        var source = new TapCodecsRegistry().registerToTapValue(DriverGroup.class, (raw, field) -> {
            lists.getLast().add(new DriverNumber(lists.size() - 1));
            return new TapRawValue("other");
        }).registerToTapValue(DriverNumber.class, (raw, field) -> {
            int i = ((DriverNumber) raw).value().intValue();
            calls.add(i);
            if (i > 0) lists.get(i - 1).add(new DriverNumber(i - 1));
            return TapNumberValue.ofNumber((long) i);
        });
        try (var writer = writer(directory)) {
            write(writer, decode(snapshot, order(row), source));
            assertThat(calls).containsExactly(11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1, 0);
            for (int i = 0; i < lists.size(); i++) {
                assertThat(lastInsert()).containsEntry("field" + i, List.of((long) i));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void cyclicChildEditsCannotDeliverAStaleRow(boolean snapshot) {
        var left = new ArrayList<DriverNumber>();
        var right = new ArrayList<DriverNumber>();
        var row = new LinkedHashMap<String, Object>();
        row.put("left", new TapRawValue(left));
        row.put("right", new TapRawValue(right));
        row.put("later", new DriverGroup(1L));
        var source = new TapCodecsRegistry().registerToTapValue(DriverGroup.class, (raw, field) -> {
            right.add(new DriverNumber(0));
            return new TapRawValue("other");
        }).registerToTapValue(DriverNumber.class, (raw, field) -> {
            int i = ((DriverNumber) raw).value().intValue();
            if (i > 100) throw new AssertionError("Unbounded codec invocation");
            var other = i % 2 == 0 ? left : right;
            other.clear();
            other.add(new DriverNumber(i + 1));
            return TapNumberValue.ofNumber((long) i);
        });
        assertThatThrownBy(() -> decode(snapshot, order(row), source))
                .isInstanceOf(java.util.ConcurrentModificationException.class);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void refreshedListKeepsRepeatedConversionsInOrder(boolean snapshot, @TempDir Path directory) throws Exception {
        var child = new DriverNumber(1L);
        var list = new ArrayList<>(List.of(child, child));
        var row = new LinkedHashMap<String, Object>();
        row.put("items", new TapRawValue(list));
        row.put("later", new DriverGroup(1L));
        var calls = new ArrayList<Object>();
        var source = new TapCodecsRegistry().registerToTapValue(DriverNumber.class, (value, type) -> {
            calls.add(value);
            return TapNumberValue.ofNumber((long) calls.size());
        }).registerToTapValue(DriverGroup.class, (value, type) -> {
            list.add(child);
            return new TapRawValue("other");
        });
        try (var writer = writer(directory)) {
            write(writer, decode(snapshot, order(row), source));
            assertThat(lastInsert()).containsEntry("items", List.of(1L, 2L, 3L));
            assertThat(calls).containsExactly(child, child, child);
            assertThat(list).containsExactly(child, child, child);
        }
    }

    @ParameterizedTest
    @CsvSource({"true,true", "true,false", "false,true", "false,false"})
    void replacingOneAliasKeepsTheOtherPosition(boolean snapshot, boolean array, @TempDir Path directory)
            throws Exception {
        var child = new DriverNumber(1L);
        Object[] values = {child, child};
        var list = java.util.Arrays.asList(values);
        var row = new LinkedHashMap<String, Object>();
        row.put("items", new TapRawValue(array ? values : list));
        row.put("later", new DriverGroup(1L));
        var calls = new ArrayList<Object>();
        var source = new TapCodecsRegistry().registerToTapValue(DriverNumber.class, (value, type) -> {
            calls.add(value);
            return TapNumberValue.ofNumber((long) calls.size());
        }).registerToTapValue(DriverGroup.class, (value, type) -> {
            list.set(0, null);
            return new TapRawValue("other");
        });
        try (var writer = writer(directory)) {
            write(writer, decode(snapshot, order(row), source));
            var result = lastInsert().get("items");
            if (array) assertThat((Object[]) result).containsExactly(null, 2L);
            else assertThat(result).isEqualTo(java.util.Arrays.asList(null, 2L));
            assertThat(calls).containsExactly(child, child);
            assertThat(values).containsExactly(null, child);
        }
    }

    @ParameterizedTest
    @CsvSource({"true,true,box", "true,false,box", "false,true,box", "false,false,box",
            "true,true,raw", "true,false,raw", "false,true,raw", "false,false,raw",
            "true,true,reusedList", "false,true,reusedList", "true,false,reusedList", "false,false,reusedList",
            "true,true,reusedMap", "false,true,reusedMap", "true,false,reusedMap", "false,false,reusedMap",
            "true,true,reusedArray", "false,true,reusedArray", "true,false,reusedArray", "false,false,reusedArray",
            "true,true,list", "true,false,list", "false,true,list", "false,false,list",
            "true,true,map", "true,false,map", "false,true,map", "false,false,map",
            "true,true,array", "true,false,array", "false,true,array", "false,false,array"})
    void latestCodecNumberObservesTheLastEdit(boolean snapshot, boolean exact, String layout,
            @TempDir Path directory)
            throws Exception {
        var next = exact ? new BigDecimal("23.50") : new BigDecimal(BigInteger.TEN.pow(34).add(BigInteger.ONE));
        var shared = TapNumberValue.ofNumber(1L);
        var list = List.<Object>of(shared);
        var array = new Object[]{shared};
        var map = Map.<String, Object>of("n", shared);
        var row = new LinkedHashMap<String, Object>();
        row.put("first", new DriverNumber(2L));
        row.put("last", new DriverNumber(1L));
        row.put("later", new DriverGroup(1L));
        var source = new TapCodecsRegistry().registerToTapValue(DriverNumber.class, (raw, type) -> {
            shared.setNumberValue(((DriverNumber) raw).value());
            return switch (layout) {
                case "box" -> shared;
                case "reusedList" -> new TapArrayValue(list);
                case "reusedArray" -> new TapRawValue(array);
                case "reusedMap" -> new TapMapValue(map);
                case "raw" -> new TapRawValue(shared);
                case "list" -> new TapArrayValue(List.of(shared));
                case "array" -> new TapRawValue(new Object[]{shared});
                case "map" -> new TapMapValue(Map.of("n", shared));
                default -> throw new AssertionError();
            };
        }).registerToTapValue(DriverGroup.class, (raw, type) -> {
            shared.setNumberValue(next);
            return new TapRawValue("other");
        });
        try (var writer = writer(directory)) {
            if (exact) {
                write(writer, decode(snapshot, order(row), source));
                switch (layout) {
                    case "list", "reusedList" -> assertThat(lastInsert()).containsEntry("first", List.of(2L))
                            .containsEntry("last", List.of(next));
                    case "array", "reusedArray" -> {
                        assertThat((Object[]) lastInsert().get("first")).containsExactly(2L);
                        assertThat((Object[]) lastInsert().get("last")).containsExactly(next);
                    }
                    case "map", "reusedMap" -> assertThat(lastInsert()).containsEntry("first", Map.of("n", 2L))
                            .containsEntry("last", Map.of("n", next));
                    default -> assertThat(lastInsert()).containsEntry("first", 2L).containsEntry("last", next);
                }
            } else {
                assertRejectedNumber(next, () -> write(writer, decode(snapshot, order(row), source)));
                assertThat(writes).isEmpty();
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"true,true", "true,false", "false,true", "false,false"})
    void aChangedNumericBoxReachesItsOuterFallback(boolean snapshot, boolean exact, @TempDir Path directory)
            throws Exception {
        var next = exact ? new BigDecimal("23.50") : new BigDecimal(BigInteger.TEN.pow(34).add(BigInteger.ONE));
        var inner = TapNumberValue.ofNumber(1L);
        var outer = new TapRawValue();
        outer.setOriginValue(inner);
        var row = new LinkedHashMap<String, Object>();
        row.put("wrapped", outer);
        row.put("later", new DriverGroup(1L));
        var source = numberCodecs().registerToTapValue(DriverGroup.class, (raw, type) -> {
            inner.setNumberValue(next);
            return new TapRawValue("other");
        });
        try (var writer = writer(directory)) {
            if (exact) {
                write(writer, decode(snapshot, order(row), source));
                assertThat(lastInsert()).containsEntry("wrapped", next);
            } else {
                assertRejectedNumber(next, () -> write(writer, decode(snapshot, order(row), source)));
                assertThat(writes).isEmpty();
            }
            assertThat(outer.getOriginValue()).isSameAs(inner);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aFailedSiblingStillRestoresTheRenamedDriverChild(boolean snapshot, @TempDir Path directory) throws Exception {
        var invalid = BigInteger.TEN.pow(34).add(BigInteger.ONE);
        var child = new DriverNumber(1L);
        var map = new DriverMap();
        map.put("old", child);
        var row = new LinkedHashMap<String, Object>();
        row.put("data", map);
        row.put("later", new DriverGroup(1L));
        row.put("invalid", invalid);
        var calls = new ArrayList<Object>();
        var source = new TapCodecsRegistry().registerToTapValue(DriverNumber.class, (value, type) -> {
            calls.add(value);
            return TapNumberValue.ofNumber((long) calls.size());
        }).registerToTapValue(DriverMap.class, (value, type) -> new TapMapValue(map))
                .registerToTapValue(DriverGroup.class, (raw, type) -> {
                    map.put("new", map.remove("old"));
                    return new TapRawValue("other");
                });
        try (var writer = writer(directory)) {
            assertRejectedNumber(invalid, () -> decode(snapshot, order(row), source));
            assertThat(writes).isEmpty();
            write(writer, decode(snapshot, order(Map.of("data", map)), source));
            assertThat(lastInsert()).containsEntry("data", Map.of("new", 2L));
            assertThat(map.get("new")).isSameAs(child);
            assertThat(calls).containsExactly(child, child);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aFailedSiblingRestoresTheMovedListFallback(boolean snapshot, @TempDir Path directory) throws Exception {
        var box = new TapRawValue();
        box.setOriginValue(BigInteger.TEN.pow(38));
        var invalid = BigInteger.TEN.pow(34).add(BigInteger.ONE);
        var list = new DriverList();
        list.addAll(List.of(box, "other"));
        var row = new LinkedHashMap<String, Object>();
        row.put("data", list);
        row.put("later", new DriverGroup(1L));
        row.put("invalid", invalid);
        var source = numberCodecs().registerToTapValue(DriverList.class, (raw, field) -> new TapRawValue(list))
                .registerToTapValue(DriverGroup.class, (raw, field) -> {
                    java.util.Collections.reverse(list);
                    return new TapRawValue("other");
                });
        try (var writer = writer(directory)) {
            assertRejectedNumber(invalid, () -> decode(snapshot, order(row), source));
            assertThat(writes).isEmpty();
            assertThat(list.getLast()).isSameAs(box);
            box.setOriginValue(BigInteger.TEN.pow(39));
            write(writer, decode(snapshot, order(Map.of("data", list)), source));
            assertThat(lastInsert()).containsEntry("data", List.of("other", BigDecimal.TEN.pow(39)));
        }
    }

    @ParameterizedTest
    @CsvSource({"true,true,list", "true,false,list", "false,true,list", "false,false,list",
            "true,true,nested", "true,false,nested", "false,true,nested", "false,false,nested",
            "true,true,movedNested", "true,false,movedNested", "false,true,movedNested", "false,false,movedNested",
            "true,true,movedList", "true,false,movedList", "false,true,movedList", "false,false,movedList",
            "true,true,plainArray", "true,false,plainArray", "false,true,plainArray", "false,false,plainArray",
            "true,true,movedArray", "true,false,movedArray", "false,true,movedArray", "false,false,movedArray"})
    void aCopiedListRetainsItsForwardedFallback(boolean snapshot, boolean exact, String layout,
            @TempDir Path directory)
            throws Exception {
        boolean move = layout.startsWith("moved");
        var original = BigInteger.TEN.pow(38);
        var replacement = exact ? BigInteger.TEN.pow(39) : BigInteger.TEN.pow(34).add(BigInteger.ONE);
        var box = new TapRawValue();
        box.setOriginValue(original);
        var list = new DriverList();
        list.addAll(List.of(box, original));
        var row = new LinkedHashMap<String, Object>();
        row.put("data", list);
        row.put("later", new DriverGroup(1L));
        var source = numberCodecs().registerToTapValue(DriverList.class,
                (raw, field) -> {
                    var copy = new ArrayList<>(list);
                    if (move) {
                        copy.add(copy.getFirst());
                        copy.set(0, "new");
                    }
                    if (layout.equals("nested") || layout.equals("movedNested"))
                        return new TapRawValue(new TapArrayValue(copy));
                    return layout.endsWith("Array") ? new TapRawValue(copy.toArray()) : new TapArrayValue(copy);
                })
                .registerToTapValue(DriverGroup.class, (raw, field) -> {
                    box.setOriginValue(replacement);
                    return new TapRawValue("other");
                });
        try (var writer = writer(directory)) {
            if (exact) {
                write(writer, decode(snapshot, order(row), source));
                var expected = move ? List.of("new", new BigDecimal(original), new BigDecimal(replacement))
                        : List.of(new BigDecimal(replacement), new BigDecimal(original));
                if (layout.endsWith("Array"))
                    assertThat((Object[]) lastInsert().get("data")).containsExactly(expected.toArray());
                else assertThat(lastInsert()).containsEntry("data", expected);
            } else {
                assertRejectedNumber(replacement, () -> decode(snapshot, order(row), source));
                assertThat(writes).isEmpty();
            }
            assertThat(list.getFirst()).isSameAs(box);
            assertThat(list.getLast()).isSameAs(original);
        }
    }

    @ParameterizedTest
    @CsvSource({"true,true,false", "true,false,false", "false,true,false", "false,false,false",
            "true,true,true", "true,false,true", "false,true,true", "false,false,true"})
    void aCopiedMapRetainsItsForwardedFallback(boolean snapshot, boolean exact, boolean move, @TempDir Path directory)
            throws Exception {
        var original = BigInteger.TEN.pow(38);
        var replacement = exact ? BigInteger.TEN.pow(39) : BigInteger.TEN.pow(34).add(BigInteger.ONE);
        var box = new TapRawValue();
        box.setOriginValue(original);
        var map = new DriverMap();
        map.put("item", box);
        map.put("bare", original);
        var row = new LinkedHashMap<String, Object>();
        row.put("data", map);
        row.put("later", new DriverGroup(1L));
        var source = numberCodecs().registerToTapValue(DriverMap.class,
                (raw, field) -> {
                    var copy = new LinkedHashMap<>(map);
                    if (move) copy.put("renamed", copy.remove("item"));
                    return new TapMapValue(copy);
                })
                .registerToTapValue(DriverGroup.class, (raw, field) -> {
                    box.setOriginValue(replacement);
                    return new TapRawValue("other");
                });
        try (var writer = writer(directory)) {
            if (exact) {
                write(writer, decode(snapshot, order(row), source));
                assertThat(lastInsert()).containsEntry("data", Map.of(
                        move ? "renamed" : "item", new BigDecimal(replacement), "bare", new BigDecimal(original)));
            } else {
                assertRejectedNumber(replacement, () -> decode(snapshot, order(row), source));
                assertThat(writes).isEmpty();
            }
            assertThat(map.get("item")).isSameAs(box);
            assertThat(map.get("bare")).isSameAs(original);
        }
    }

    @ParameterizedTest
    @CsvSource({"true,true", "true,false", "false,true", "false,false"})
    void refreshedMapKeepsSurvivingConversionsByKey(boolean snapshot, boolean reorder, @TempDir Path directory) throws Exception {
        var child = new DriverNumber(1L);
        var map = new LinkedHashMap<String, Object>();
        map.put("a", child);
        map.put("b", child);
        var row = new LinkedHashMap<String, Object>();
        row.put("items", new TapRawValue(map));
        row.put("later", new DriverGroup(1L));
        var calls = new ArrayList<Object>();
        var source = new TapCodecsRegistry().registerToTapValue(DriverNumber.class, (value, type) -> {
            calls.add(value);
            return TapNumberValue.ofNumber((long) calls.size());
        }).registerToTapValue(DriverGroup.class, (value, type) -> {
            var first = map.remove("a");
            if (reorder) map.put("a", first);
            return new TapRawValue("other");
        });
        try (var writer = writer(directory)) {
            write(writer, decode(snapshot, order(row), source));
            assertThat(lastInsert()).containsEntry("items", reorder ? Map.of("a", 1L, "b", 2L) : Map.of("b", 2L));
            assertThat(calls).containsExactly(child, child);
            assertThat(map.get("b")).isSameAs(child);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void renamedDriverChildIsRestoredForTheNextRead(boolean snapshot, @TempDir Path directory) throws Exception {
        var child = new DriverNumber(1L);
        var map = new DriverMap();
        map.put("old", child);
        var calls = new ArrayList<Object>();
        var source = new TapCodecsRegistry().registerToTapValue(DriverNumber.class, (value, type) -> {
            calls.add(value);
            return TapNumberValue.ofNumber((long) calls.size());
        }).registerToTapValue(DriverMap.class, (value, type) -> {
            if (map.containsKey("old")) map.put("new", map.remove("old"));
            return new TapMapValue(map);
        });
        try (var writer = writer(directory)) {
            for (long count = 1; count <= 2; count++) {
                write(writer, decode(snapshot, order(Map.of("data", map)), source));
                assertThat(lastInsert()).containsEntry("data", Map.of("new", count));
            }
            assertThat(map.get("new")).isSameAs(child);
            assertThat(calls).containsExactly(child, child);
        }
    }

    @ParameterizedTest
    @CsvSource({"true,true,true", "true,false,true", "false,true,true", "false,false,true",
            "true,true,false", "true,false,false", "false,true,false", "false,false,false"})
    void movedFallbackKeepsItsBox(boolean snapshot, boolean rename, boolean later, @TempDir Path directory) throws Exception {
        var box = new TapRawValue();
        box.setOriginValue(BigInteger.TEN.pow(38));
        var invalid = BigInteger.TEN.pow(34).add(BigInteger.ONE);
        var list = new DriverList();
        list.add(box);
        list.add("other");
        var map = new DriverMap();
        map.put("old", box);
        var row = new LinkedHashMap<String, Object>();
        row.put("data", rename ? map : list);
        row.put("later", new DriverGroup(1L));
        var source = numberCodecs().registerToTapValue(DriverMap.class, (raw, field) -> {
            if (!later) map.put("new", map.remove("old"));
            return new TapMapValue(map);
        }).registerToTapValue(DriverList.class, (raw, field) -> {
            if (!later) java.util.Collections.reverse(list);
            return new TapRawValue(list);
        }).registerToTapValue(DriverGroup.class, (raw, field) -> {
            if (later) {
                if (rename) map.put("new", map.remove("old"));
                else java.util.Collections.reverse(list);
            }
            box.setOriginValue(invalid);
            return new TapRawValue("other");
        });
        try (var writer = writer(directory)) {
            assertRejectedNumber(invalid, () -> decode(snapshot, order(row), source));
            assertThat(writes).isEmpty();
            assertThat(rename ? map.get("new") : list.getLast()).isSameAs(box);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aRenamedFallbackDoesNotCaptureAnUnchangedSibling(boolean snapshot, @TempDir Path directory) throws Exception {
        var number = BigInteger.TEN.pow(38);
        var next = BigInteger.TEN.pow(39);
        var box = new TapRawValue();
        box.setOriginValue(number);
        var map = new DriverMap();
        map.put("old", box);
        map.put("id", number);
        var row = new LinkedHashMap<String, Object>();
        row.put("data", map);
        row.put("later", new DriverGroup(1L));
        var source = numberCodecs().registerToTapValue(DriverMap.class, (raw, field) -> {
            map.put("new", map.remove("old"));
            return new TapMapValue(map);
        }).registerToTapValue(DriverGroup.class, (raw, field) -> {
            box.setOriginValue(next);
            return new TapRawValue("other");
        });
        try (var writer = writer(directory)) {
            write(writer, decode(snapshot, order(row), source));
            assertThat(lastInsert()).containsEntry("data", Map.of("id", new BigDecimal(number), "new", new BigDecimal(next)));
            assertThat(map.get("id")).isSameAs(number);
            assertThat(map.get("new")).isSameAs(box);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aMovedFallbackDoesNotCaptureAnUnchangedSibling(boolean snapshot, @TempDir Path directory) throws Exception {
        var number = BigInteger.TEN.pow(38);
        var next = BigInteger.TEN.pow(39);
        var box = new TapRawValue();
        box.setOriginValue(number);
        var list = new DriverList();
        list.addAll(List.of(box, number, "other"));
        var row = new LinkedHashMap<String, Object>();
        row.put("data", list);
        row.put("later", new DriverGroup(1L));
        var source = numberCodecs().registerToTapValue(DriverList.class, (raw, field) -> {
            java.util.Collections.reverse(list);
            return new TapRawValue(list);
        }).registerToTapValue(DriverGroup.class, (raw, field) -> {
            box.setOriginValue(next);
            return new TapRawValue("other");
        });
        try (var writer = writer(directory)) {
            write(writer, decode(snapshot, order(row), source));
            assertThat(lastInsert()).containsEntry("data", List.of("other", new BigDecimal(number), new BigDecimal(next)));
            assertThat(list.get(1)).isSameAs(number);
            assertThat(list.getLast()).isSameAs(box);
        }
    }

    @ParameterizedTest
    @CsvSource({"true,true,box", "true,false,box", "false,true,box", "false,false,box",
            "true,true,list", "true,false,list", "false,true,list", "false,false,list",
            "true,true,map", "true,false,map", "false,true,map", "false,false,map",
            "true,true,array", "true,false,array", "false,true,array", "false,false,array"})
    void aCodecIntroducedFallbackIsRecheckedBeforeHandoff(boolean snapshot, boolean exact, String shape,
            @TempDir Path directory) throws Exception {
        var number = exact ? BigInteger.TEN.pow(38) : BigInteger.TEN.pow(34).add(BigInteger.ONE);
        var box = new TapRawValue();
        box.setOriginValue(List.of(new DriverNumber(1L)));
        var row = new LinkedHashMap<String, Object>();
        row.put("data", new DriverGroup(1L));
        row.put("later", new DriverGroup(2L));
        var source = numberCodecs().registerToTapValue(DriverGroup.class, (raw, field) -> {
            if (raw == row.get("data")) return new TapRawValue(switch (shape) {
                case "list" -> List.of(box);
                case "map" -> Map.of("n", box);
                case "array" -> new Object[] {box};
                default -> box;
            });
            box.setOriginValue(List.of(new DriverNumber(number)));
            return new TapRawValue("other");
        });
        try (var writer = writer(directory)) {
            if (exact) {
                write(writer, decode(snapshot, order(row), source));
                var numbers = List.of(new BigDecimal(number));
                Object expected = switch (shape) {
                    case "list" -> List.of(numbers);
                    case "map" -> Map.of("n", numbers);
                    case "array" -> new Object[] {numbers};
                    default -> numbers;
                };
                assertThat(lastInsert().get("data")).isEqualTo(expected);
            } else {
                assertRejectedNumber(number, () -> decode(snapshot, order(row), source));
                assertThat(writes).isEmpty();
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"true,true", "true,false", "false,true", "false,false"})
    void reusedContainerResultKeepsEachPayload(boolean snapshot, boolean reverse, @TempDir Path directory)
            throws Exception {
        var first = BigInteger.TEN.pow(38);
        var second = BigInteger.TEN.pow(37);
        var row = new LinkedHashMap<String, Object>();
        row.put("a", new DriverGroup(first));
        row.put("b", new DriverGroup(second));
        var box = new TapRawValue();
        var source = numberCodecs().registerToTapValue(DriverGroup.class, (value, field) -> {
            box.setValue(List.of(((DriverGroup) value).number()));
            return box;
        });
        try (var writer = writer(directory)) {
            write(writer, decode(snapshot, order(reverse ? new LinkedHashMap<>(row.reversed()) : row), source));
            assertThat(lastInsert()).containsEntry("a", List.of(new BigDecimal(first)))
                    .containsEntry("b", List.of(new BigDecimal(second)));
            assertThat(box.getValue()).isEqualTo(List.of(reverse ? first : second));
        }
    }

    @ParameterizedTest
    @CsvSource({"true,true,number", "true,false,number", "false,true,number", "false,false,number",
            "true,true,clock", "true,false,clock", "false,true,clock", "false,false,clock",
            "true,true,invalid", "true,false,invalid", "false,true,invalid", "false,false,invalid"})
    void reusedRawResultKeepsContainerAndScalar(boolean snapshot, boolean reverse, String kind,
            @TempDir Path directory) throws Exception {
        var box = new TapRawValue();
        var source = new TapCodecsRegistry().registerToTapValue(DriverClock.class, (raw, type) -> {
            box.setValue(((DriverClock) raw).value());
            return box;
        });
        boolean invalid = kind.equals("invalid");
        var number = invalid ? BigInteger.TEN.pow(34).add(BigInteger.ONE) : BigInteger.TEN.pow(38);
        var items = List.of(number);
        Object scalar = kind.equals("clock") ? OffsetTime.parse("07:45:12.123456789+05:45") : 9L;
        var row = new LinkedHashMap<String, Object>();
        row.put("items", new DriverClock(items));
        row.put("scalar", new DriverClock(scalar));
        var input = order(reverse ? new LinkedHashMap<>(row.reversed()) : row);
        try (var writer = writer(directory)) {
            if (invalid) {
                assertRejectedNumber(number, () -> write(writer, decode(snapshot, input, source)));
                assertThat(writes).isEmpty();
            } else {
                write(writer, decode(snapshot, input, source));
                assertThat(lastInsert()).containsEntry("items", List.of(new BigDecimal(number)))
                        .containsEntry("scalar", scalar);
            }
            // A rejected member stops conversion before a later field can reuse the box.
            assertThat(box.getValue()).isSameAs(invalid || reverse ? items : scalar);
        }
    }

    @ParameterizedTest
    @CsvSource({"true,true", "true,false", "false,true", "false,false"})
    void changedNestedOriginIsReadBeforeDelivery(boolean snapshot, boolean exact, @TempDir Path directory)
            throws Exception {
        var initial = BigInteger.TEN.pow(38);
        var next = exact ? BigInteger.TEN.pow(37) : BigInteger.TEN.pow(34).add(BigInteger.ONE);
        var inner = new TapRawValue();
        inner.setOriginValue(initial);
        var outer = new TapRawValue();
        outer.setOriginValue(inner);
        var row = new LinkedHashMap<String, Object>();
        row.put("first", initial);
        row.put("wrapped", outer);
        row.put("later", new DriverGroup(1L));
        row.put("last", initial);
        var source = new TapCodecsRegistry().registerToTapValue(DriverGroup.class, (raw, type) -> {
            inner.setOriginValue(next);
            return new TapRawValue("other");
        });
        try (var writer = writer(directory)) {
            if (exact) {
                write(writer, decode(snapshot, order(row), source));
                assertThat(lastInsert()).containsEntry("wrapped", new BigDecimal(next))
                        .containsEntry("first", new BigDecimal(initial)).containsEntry("last", new BigDecimal(initial));
            } else {
                assertRejectedNumber(next, () -> write(writer, decode(snapshot, order(row), source)));
                assertThat(writes).isEmpty();
            }
            assertThat(outer.getOriginValue()).isSameAs(inner);
            assertThat(inner.getOriginValue()).isSameAs(next);
        }
    }

    @ParameterizedTest
    @CsvSource({"true,true", "true,false", "false,true", "false,false"})
    void aReusedRawBoxKeepsTextAndNumbers(boolean snapshot, boolean exact, @TempDir Path directory)
            throws Exception {
        var box = new TapRawValue();
        var source = new TapCodecsRegistry().registerToTapValue(DriverClock.class, (raw, type) -> {
            box.setValue(((DriverClock) raw).value());
            return box;
        });
        var number = exact ? BigInteger.TEN.pow(38) : BigInteger.TEN.pow(34).add(BigInteger.ONE);
        var clock = OffsetTime.parse("07:45:12.123456789+05:45");
        var scalar = new DriverClock(2L);
        var values = Map.of("text", new DriverClock("first"), "number", new DriverClock(number), "last", scalar);
        var keys = new ArrayList<>(List.of("text", "number", "last"));
        try (var writer = writer(directory)) {
            for (int i = 0; i < keys.size(); i++) {
                for (var fields : List.of(keys, keys.reversed())) {
                    var row = new LinkedHashMap<String, Object>();
                    fields.forEach(key -> row.put(key, values.get(key)));
                    row.put("clock", new DriverClock(clock));
                    row.put("items", new DriverClock(List.of(2L)));
                    row.put("again", scalar);
                    if (exact) {
                        write(writer, decode(snapshot, order(row), source));
                        assertThat(lastInsert()).as("field order %s", fields)
                                .containsEntry("text", "first").containsEntry("number", new BigDecimal(number))
                                .containsEntry("last", 2L).containsEntry("again", 2L)
                                .containsEntry("clock", clock).containsEntry("items", List.of(2L));
                    } else {
                        assertRejectedNumber(number, () -> write(writer, decode(snapshot, order(row), source)));
                        assertThat(writes).isEmpty();
                    }
                }
                java.util.Collections.rotate(keys, 1);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"true,true", "true,false", "false,true", "false,false"})
    void aReplacedInnerPayloadReachesItsOuterFallback(boolean snapshot, boolean exact, @TempDir Path directory)
            throws Exception {
        var next = exact ? BigInteger.TEN.pow(37) : BigInteger.TEN.pow(34).add(BigInteger.ONE);
        var inner = new TapRawValue(new DriverNumber(1L));
        var outer = new TapRawValue();
        outer.setOriginValue(inner);
        var row = new LinkedHashMap<String, Object>();
        row.put("wrapped", outer);
        row.put("later", new DriverGroup(1L));
        var source = numberCodecs().registerToTapValue(DriverGroup.class, (raw, type) -> {
            inner.setValue(next);
            return new TapRawValue("other");
        });
        try (var writer = writer(directory)) {
            if (exact) {
                write(writer, decode(snapshot, order(row), source));
                assertThat(lastInsert()).containsEntry("wrapped", new BigDecimal(next)).containsEntry("later", "other");
            } else {
                assertRejectedNumber(next, () -> write(writer, decode(snapshot, order(row), source)));
                assertThat(writes).isEmpty();
            }
            assertThat(outer.getOriginValue()).isSameAs(inner);
            assertThat(inner.getValue()).isSameAs(next);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aSharedDriverListKeepsItsCopiedResult(boolean snapshot, @TempDir Path directory) throws Exception {
        var calls = new ArrayList<Object>();
        var source = numberCodecs().registerToTapValue(DriverList.class, (raw, field) -> {
            var items = (DriverList) raw;
            calls.add(items);
            java.util.Collections.reverse(items);
            return new TapArrayValue(new ArrayList<>(items));
        });
        var list = new DriverList();
        list.add(new DriverNumber(1L));
        list.add(new DriverNumber(2L));
        var row = new LinkedHashMap<String, Object>();
        row.put("first", list);
        row.put("second", list);
        try (var writer = writer(directory)) {
            write(writer, decode(snapshot, order(row), source));
            assertThat(lastInsert()).containsEntry("first", List.of(2L, 1L)).containsEntry("second", List.of(2L, 1L));
            assertThat(calls).containsExactly(list);
            assertThat(list).containsExactly(new DriverNumber(2L), new DriverNumber(1L));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void preconvertedArrayKeepsNumericOrigin(boolean snapshot, @TempDir Path directory) throws Exception {
        var value = TapNumberValue.ofNumber(9007199254740993L);
        value.setOriginType("driver-int64");
        var single = new TapFloatValue();
        single.setValue(1.25d);
        single.setOriginType("driver-float");
        var wide = new TapDoubleValue();
        wide.setValue(2.5d);
        wide.setOriginType("driver-double");
        var array = new TapArrayValue(List.of(value, single, wide));
        var origins = new ArrayList<String>();
        try (var writer = writer(directory, target -> target.registerFromTapValue(TapNumberValue.class, number -> {
            origins.add(number.getOriginType());
            return number.numberValue();
        }).registerFromTapValue(TapFloatValue.class, number -> {
            origins.add(number.getOriginType());
            return number.getValue().floatValue();
        }).registerFromTapValue(TapDoubleValue.class, number -> {
            origins.add(number.getOriginType());
            return number.getValue();
        }))) {
            write(writer, decode(snapshot, order(Map.of("items", array)), new TapCodecsRegistry()));
            assertThat(lastInsert()).containsEntry("items", List.of(9007199254740993L, 1.25f, 2.5d));
            assertThat(origins).containsExactly("driver-int64", "driver-float", "driver-double");
            assertThat(array.getValue().get(0)).isSameAs(value);
        }
    }

    @ParameterizedTest
    @CsvSource({"true,true", "true,false", "false,true", "false,false"})
    void sharedDriverListRestoresBothOriginalBoxes(boolean snapshot, boolean reject, @TempDir Path directory)
            throws Exception {
        var number = BigInteger.TEN.pow(38);
        var first = new TapRawValue();
        var second = new TapRawValue();
        first.setOriginValue(number);
        second.setOriginValue(number);
        var list = new DriverList();
        list.add(first);
        list.add(second);
        var source = numberCodecs().registerToTapValue(DriverList.class, (raw, field) -> new TapRawValue(raw));
        var row = new LinkedHashMap<String, Object>();
        row.put("a", list);
        row.put("b", list);
        try (var writer = writer(directory)) {
            if (reject) {
                var invalid = BigInteger.TEN.pow(34).add(BigInteger.ONE);
                row.put("bad", invalid);
                assertRejectedNumber(invalid, () -> decode(snapshot, order(row), source));
                assertThat(writes).isEmpty();
            } else {
                write(writer, decode(snapshot, order(row), source));
                var expected = List.of(new BigDecimal(number), new BigDecimal(number));
                assertThat(lastInsert()).containsEntry("a", expected).containsEntry("b", expected);
            }
            assertThat(list.get(0)).isSameAs(first);
            assertThat(list.get(1)).isSameAs(second);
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
                var input = order(row);
                write(writer, decode(snapshot, input, source));
                assertThat(lastInsert())
                        .containsOnly(Map.entry("n", new BigDecimal(wide)), Map.entry("items", exact),
                                Map.entry("changed", 6d));
            }
        }
    }

    @Test
    void reverseArrayCodecStillConvertsTheChildren(@TempDir Path directory) throws Exception {
        var time = java.time.LocalTime.of(1, 2, 3, 123456789);
        var input = order(Map.of("times", List.of(time)));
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
            write(writer, TapEventCodec.decodeChange(input, new TapCodecsRegistry(), Map.of()));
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
        var insert = order(source);
        var update = TapUpdateRecordEvent.create().table("orders").before(source).after(Map.of("qty", (byte) 1));
        var codecs = new TapCodecsRegistry();
        try (var writer = writer(directory)) {
            write(writer, TapEventCodec.decodeSnapshotRow(insert, codecs, Map.of()),
                    TapEventCodec.decodeChange(insert, codecs, Map.of()), TapEventCodec.decodeChange(update, codecs, Map.of()));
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
        var input = order(Map.of("nested", boxed,
                "wide", new TapRawValue(BigInteger.TEN.pow(38))));
        var codecs = new TapCodecsRegistry();
        try (var writer = writer(directory)) {
            write(writer, TapEventCodec.decodeChange(input, codecs, Map.of()));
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
            var input = order(Map.of("data", box));
            write(writer, decode(snapshot, input, source));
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
        var source = numberCodecs();
        var invalid = BigInteger.TEN.pow(34).add(BigInteger.ONE);
        try (var writer = writer(directory)) {
            for (Number number : List.of(invalid, new BigDecimal(invalid))) {
                var input = order(
                        Map.of("data", new TapRawValue(new DriverNumber(number))));
                assertRejectedNumber(number, () -> write(writer, decode(snapshot, input, source)));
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
                    var input = order(Map.of("data", new DriverGroup(number)));
                    var count = writes.size();
                    if (number.equals(wide)) {
                        write(writer, decode(snapshot, input, source));
                        assertThat(writes).hasSize(count + 1);
                        assertThat(lastInsert())
                                .containsEntry("data", List.of(new BigDecimal(wide)));
                    } else {
                        assertRejectedNumber(number, () -> decode(snapshot, input, source));
                        assertThat(writes).hasSize(count);
                    }
                    assertThat(calls).containsExactly("group", "number");
                }
            }
        }
    }

    @Test
    void exactPdkNumbersReachTheCallbackFromBothNativeAndRegisteredSources(@TempDir Path directory) throws Exception {
        var source = numberCodecs();
        List<Number> values = List.of(9007199254740993L, Long.MAX_VALUE, BigInteger.ONE,
                BigInteger.ONE.shiftLeft(63), new BigDecimal("12345678901234567890.123400"));
        var input = order(Map.of(
                "native", values.stream().map(TapNumberValue::ofNumber).toList(),
                "registered", values.stream().map(DriverNumber::new).toList()));
        var row = TapEventCodec.decodeSnapshotRow(input, source, Map.of());
        try (var writer = writer(directory)) {
            write(writer, row);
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
            var bad = order(Map.of("n", n));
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
        var input = order(Map.of(
                "explicit", new TapRawValue((short) 25), "custom", new DriverNumber((short) 25),
                "nested", List.of(new TapRawValue(1), new DriverNumber(wide))));
        var row = TapEventCodec.decodeChange(input, source, Map.of());
        // An older reader recursively unwraps unknown kinds, but its TapRawValue path
        // would expose a nested carrier as the connector's native value.
        var explicit = (ConvertedValue) row.after().get("explicit");
        assertThat(explicit.valueKind()).isEqualTo("RawNumber");
        var target = new TapCodecsRegistry().registerFromTapValue(TapRawValue.class, raw ->
                raw.getValue().getClass().getSimpleName() + ":" + raw.getValue());
        assertThat(((TapInsertRecordEvent) TapEventCodec.encode(row, target)).getAfter())
                .containsEntry("explicit", "Short:25").containsEntry("custom", "Long:25")
                .containsEntry("nested", List.of("Integer:1", "BigDecimal:" + wide));
        var invalid = order(Map.of(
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
                    var event = order(Map.of("a", input));
                    assertRejectedNumber(value, () -> decode(snapshot, event, source));
                }
                assertThat(calls).isEmpty();
            }
        }
        TapEventCodec.decodeChange(order(
                Map.of("a", new BigInteger[] { BigInteger.TEN }, "b", new BigDecimal[] { BigDecimal.ONE })),
                source, Map.of());
        assertThat(calls).containsExactlyInAnyOrder(BigInteger[].class, BigDecimal[].class);
    }

    private static final class DriverMap extends LinkedHashMap<String, Object> {}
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
                    var event = order(Map.of("v", container));
                    for (boolean snapshot : List.of(true, false)) {
                        assertRejectedNumber(number, () -> decode(snapshot, event, source));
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
                var input = order(Map.of("v", map));
                write(writer, decode(snapshot, input, source));
                assertThat(calls).containsExactly(1L, 2L, "list", "parent");
                assertThat(lastInsert())
                        .containsEntry("v", Map.of("child", List.of(2L, 1L)));
                assertThat(list).containsExactly(new DriverNumber(2L), new DriverNumber(1L));
                assertThat(map.get("child")).isSameAs(list);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"true,true", "true,false", "false,true", "false,false"})
    void sharedPayloadHasOneConvertedImageAcrossColumns(boolean first, boolean wrapped, @TempDir Path directory) throws Exception {
        var exact = BigInteger.TEN.pow(38);
        try (var writer = writer(directory)) {
            for (boolean snapshot : List.of(true, false)) {
                var list = new ArrayList<Object>();
                var box = new TapRawValue(list);
                var map = new DriverMap();
                map.put("child", wrapped ? box : list);
                var values = new LinkedHashMap<String, Object>();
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
                var input = order(values);
                write(writer, decode(snapshot, input, source));
                var expected = List.of(new BigDecimal(exact));
                assertThat(lastInsert())
                        .containsEntry("shared", expected).containsEntry("parent", Map.of("child", expected));
                assertThat(calls).containsExactly("parent", exact);
                assertThat(box.getValue()).isSameAs(list);
                assertThat(list).containsExactly(new DriverNumber(exact));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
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
                    var input = order(Map.of("v", map));
                    Supplier<Envelope> read = () -> decode(snapshot, input, source);
                    if (number.equals(exact)) {
                        write(writer, read.get());
                        assertThat(lastInsert())
                                .containsEntry("v", Map.of("child", replace ? new BigDecimal(exact) : List.of(new BigDecimal(exact))));
                    } else {
                        assertRejectedNumber(number, read::get);
                    }
                    assertThat(calls).containsExactly("group", "parent", number);
                    if (replace) assertThat(children).isEmpty();
                    else assertThat(children).containsExactly(new DriverNumber(number));
                }
            }
        }
        assertThat(writes).hasSize(2);
    }

    @ParameterizedTest
    @CsvSource({"reuse,true", "reuse,false", "copy,true", "copy,false",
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
                            if (decline) return new TapStringValue(null);
                            return new TapMapValue(reuse ? items : new LinkedHashMap<>(items));
                        }).registerToTapValue(DriverList.class, (raw, field) -> {
                            calls.add("container");
                            var items = (DriverList) raw;
                            if (payload) items.set(0, ((TapRawValue) items.getFirst()).getValue());
                            items.set(1, new DriverNumber(2L));
                            items.add(added);
                            if (mode.equals("null")) return null;
                            if (decline) return new TapStringValue(null);
                            return new TapArrayValue(reuse ? items : new ArrayList<>(items));
                        });
                        var items = new DriverMap();
                        if (mode.startsWith("child")) source.registerToTapValue(DriverNumber[].class,
                                (raw, field) -> {
                                    arrays.incrementAndGet();
                                    return mode.equals("childNull") ? null : new TapStringValue(null);
                                });
                        Object first = existing ? new DriverNumber[] {new DriverNumber(1L)} : new DriverNumber(1L);
                        items.put("first", first);
                        items.put("replaced", "previous");
                        var list = new DriverList();
                        list.addAll(items.values());
                        var event = order(Map.of("v", map ? items : list));
                        Supplier<Envelope> read = () -> decode(snapshot, event, source);
                        if (value.equals(exact)) {
                            write(writer, read.get());
                            var target = lastInsert();
                            Object number = nested ? new Object[] {new BigDecimal(exact)} : new BigDecimal(exact);
                            Object delivered = existing ? new Object[] {1L} : 1L;
                            assertThat(target.get("v")).usingRecursiveComparison().isEqualTo(map
                                    ? Map.of("first", delivered, "replaced", 2L, "added", number)
                                    : List.of(delivered, 2L, number));
                        } else {
                            assertRejectedNumber(value, read::get);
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
                var input = order(Map.of("data", original));
                write(writer, decode(snapshot, input, source));
                var output = lastInsert();
                assertThat((Object[]) output.get("data")).containsExactly(new BigDecimal(integer));
                assertThat(calls).containsExactly("array", "number");
                assertThat(original[0].value()).isSameAs(integer);
                calls.clear();
                var bad = order(Map.of("data", invalid));
                assertRejectedNumber(invalid[0].value(), () -> decode(snapshot, bad, source));
                assertThat(calls).containsExactly("array", "number");
            }
        }
        assertThat(writes).hasSize(2);
    }

    @ParameterizedTest
    @CsvSource({"decline,true", "decline,false", "unrelated,true", "unrelated,false", "nested,true", "nested,false"})
    void arrayConversionUsesOnlyTheSourceClass(String registration, boolean exact, @TempDir Path directory) throws Exception {
        var calls = new ArrayList<String>();
        var source = new TapCodecsRegistry().registerToTapValue(DriverNumber.class, (value, type) -> {
            calls.add("number");
            return TapNumberValue.ofNumber(((DriverNumber) value).value());
        });
        boolean decline = !registration.equals("unrelated");
        if (decline) source.registerToTapValue(DriverNumber[].class, (value, type) -> {
            calls.add("array");
            return new TapStringValue(null);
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
                var inner = new TapRawValue();
                inner.setOriginValue(original);
                var input = order(Map.of("data", registration.equals("nested") ? new TapRawValue(inner) : original));
                Supplier<Envelope> read = () -> decode(snapshot, input, source);
                if (exact) {
                    write(writer, read.get());
                    var output = lastInsert();
                    assertThat(output.get("data")).as("calls %s", calls).isEqualTo(new Object[] {new BigDecimal(number)});
                } else {
                    assertRejectedNumber(number, read::get);
                }
                assertThat(calls).containsExactlyElementsOf(decline ? List.of("array", "number") : List.of("number"));
                assertThat(original[0].value()).isSameAs(number);
            }
        }
        assertThat(writes).hasSize(exact ? 2 : 0);
    }

    @Test
    void registeredNumbersInReferenceArraysFollowTheSourceCodec(@TempDir Path directory) throws Exception {
        var source = numberCodecs();
        var integer = BigInteger.TEN.pow(38);
        var original = new DriverNumber[] {new DriverNumber(integer)};
        var values = new Object[] {original, new byte[] {1, 2}};
        try (var writer = writer(directory)) {
            var input = TapInsertRecordEvent.create().table("orders")
                    .after(Map.of("plain", values, "raw", new TapRawValue(values)));
            write(writer, TapEventCodec.decodeChange(input, source, Map.of()));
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
        var source = numberCodecs();
        var invalid = BigInteger.TEN.pow(34).add(BigInteger.ONE);
        for (Number number : List.of(invalid, new BigDecimal(invalid))) {
            var nested = new Object[] {new DriverNumber[] {new DriverNumber(number)}};
            for (Object value : List.of(nested, new TapRawValue(nested), new TapRawValue(List.of(new DriverNumber(number))),
                    new TapArrayValue(List.of(new DriverNumber(number))), new TapMapValue(Map.of("n", new DriverNumber(number))),
                    new TapRawValue(Map.of("n", new DriverNumber(number))), new TapRawValue(List.of(Map.of("n", nested))))) {
                var input = order(Map.of("array", value));
                assertRejectedNumber(number, () -> TapEventCodec.decodeChange(input, source, Map.of()));
            }
        }
    }

    @Test
    void rawReferenceArraysDeliverExactValuesAndKeepBinaryLeaves(@TempDir Path directory) throws Exception {
        var wide = BigInteger.TEN.pow(38);
        var clock = ZonedDateTime.parse("2026-11-01T01:30:12.123456789-04:00[America/New_York]");
        var binary = new byte[] {1, 2};
        var values = new Object[] {new Object[] {wide, clock}, binary};
        var input = order(Map.of("array", new TapRawValue(values)));
        try (var writer = writer(directory)) {
            write(writer, TapEventCodec.decodeChange(input, new TapCodecsRegistry(), Map.of()));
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
                var input = order(Map.of("array", new TapRawValue(nested)));
                assertRejectedNumber(number, () -> TapEventCodec.decodeChange(input, new TapCodecsRegistry(), Map.of()));
                var last = Envelope.insert(2L, "orders", Map.of("array", nested), null);
                assertThatThrownBy(() -> write(writer, ordinary, last))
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
            write(writer, TapEventCodec.decodeChange(input, new TapCodecsRegistry(), Map.of()));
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

    @ParameterizedTest
    @CsvSource({"map,true", "array,true", "raw,true", "map,false", "array,false", "raw,false"})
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
                        var input = order(Map.of("v", value));
                        Supplier<Envelope> read = () -> decode(snapshot, input, source);
                        calls.clear();
                        if (!exact) {
                            assertRejectedNumber(number, read::get);
                        } else {
                            var event = read.get();
                            if (value == direct) {
                                var box = (ConvertedValue) event.after().get("v");
                                assertThat(box.originType()).isEqualTo("driver");
                                assertThat(box.typeDescription()).isNotNull();
                            }
                            write(writer, event);
                            var expected = number.equals(wide) ? new BigDecimal(wide) : number;
                            assertThat(lastInsert()).containsOnly(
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
            var input = order(row);
            var event = TapEventCodec.decodeChange(input, source, Map.of());
            var output = ((TapInsertRecordEvent) TapEventCodec.encode(event, target)).getAfter();
            Object expected = number instanceof BigInteger n ? new BigDecimal(n) : number;
            assertThat(output).containsEntry("standard", expected).containsEntry("direct", expected)
                    .containsEntry("registered", number instanceof Short || number instanceof Integer ? 25L : expected);
        }
    }

    private record DriverClock(Object value) { }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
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
        var input = order(Map.of("values", registered, "direct", direct));
        var target = new TapCodecsRegistry().registerFromTapValue(TapRawValue.class, raw -> new DriverClock(raw.getValue()));
        try (var writer = writer(directory)) {
            for (var event : List.of(TapEventCodec.decodeSnapshotRow(input, source, Map.of()),
                    TapEventCodec.decodeChange(input, source, Map.of()))) {
                write(writer, event);
                assertThat(lastInsert())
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
                    new ConvertedValue(integer, "numeric"),
                    new ConvertedValue(List.of(integer), "array"),
                    new ConvertedValue(Map.of("n", integer), "map"),
                    new ConvertedValue(integer, "numeric", "TapNumberValue", null, null),
                    new ConvertedValue(integer, null, "ExactNumber", null, null),
                    new ConvertedValue(integer, null, "RawNumber", null, null))) {
                var invalid = Envelope.insert(2L, "orders", Map.of("nested", List.of(number)), null);
                assertThatThrownBy(() -> write(writer, ordinary, invalid))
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
                    new ConvertedValue(List.of(invalid), "array"),
                    new ConvertedValue(Map.of("n", invalid), "map"),
                    new ConvertedValue(invalid, null,
                    "ExactNumber", null, null))) {
                var last = Envelope.insert(2L, "orders", Map.of("nested", List.of(value)), null);
                assertThatThrownBy(() -> write(writer, ordinary, last))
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
        return retainedRaw(new ConvertedValue(value, null, kind, null, null));
    }

    private static Object retainedRaw(Object value) {
        return new ConvertedValue(value, null, "TapRawValue", null, null);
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
                var type = new TapRaw();
                type.setCannotWrite(true);
                raw.setTapType(type);
                raw.setOriginType("outer");
                var source = order(Map.of("n", raw));
                var row = TapEventCodec.decodeChange(source, new TapCodecsRegistry(), Map.of());
                write(writer, row);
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
        var legacy = new ConvertedValue(wide, "numeric");
        var row = Map.<String, Object>of("n", retainedRaw(wide), "legacy", legacy,
                "array", new ConvertedValue(List.of(Map.of("n", wide)), "array"),
                "nested", List.of(retainedRaw(wide), legacy));
        try (var writer = writer(directory)) {
            write(writer, Envelope.insert(1L, "orders", row, null));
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
                    var input = order(Map.of("n", outer));
                    Supplier<Envelope> read = () -> decode(snapshot, input, source);
                    calls.clear();
                    if (number.equals(wide)) {
                        var event = read.get();
                        var box = (ConvertedValue) event.after().get("n");
                        assertThat(box.originType()).isEqualTo("outer");
                        assertThat(((ConvertedValue) box.value()).originType()).isEqualTo("inner");
                        write(writer, event);
                        assertThat(lastInsert())
                                .containsOnly(Map.entry("n", List.of(new BigDecimal(wide))));
                    } else {
                        assertRejectedNumber(number, read::get);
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
        var source = numberCodecs();
        var wide = BigInteger.TEN.pow(38);
        var value = new DriverNumber(wide);
        var map = new TapRawValue(Map.of("n", value));
        map.setOriginType("driver");
        var typedMap = new TapMapValue(Map.of("n", value));
        typedMap.setOriginType("typed-map");
        var typedList = new TapArrayValue(List.of(value));
        typedList.setOriginType("typed-list");
        var input = order(Map.of(
                "map", map, "list", new TapRawValue(List.of(value)),
                "typedMap", typedMap, "typedList", typedList,
                "mixed", new TapRawValue(List.of(Map.of("array", new DriverNumber[] {value})))));
        var event = TapEventCodec.decodeChange(input, source, Map.of());
        try (var writer = writer(directory)) {
            write(writer, event);
        }
        var output = ((TapInsertRecordEvent) writes.getFirst()).getAfter();
        assertThat(output).containsEntry("map", Map.of("n", new BigDecimal(wide)))
                .containsEntry("list", List.of(new BigDecimal(wide)))
                .containsEntry("typedMap", Map.of("n", new BigDecimal(wide)))
                .containsEntry("typedList", List.of(new BigDecimal(wide)));
        assertThat(((ConvertedValue) event.after().get("typedMap")).originType()).isEqualTo("typed-map");
        assertThat(((ConvertedValue) event.after().get("typedList")).originType()).isEqualTo("typed-list");
        var nested = (Map<?, ?>) ((List<?>) output.get("mixed")).getFirst();
        assertThat((Object[]) nested.get("array")).containsExactly(new BigDecimal(wide));
        assertThat(((ConvertedValue) event.after().get("map")).originType()).isEqualTo("driver");
    }
}
