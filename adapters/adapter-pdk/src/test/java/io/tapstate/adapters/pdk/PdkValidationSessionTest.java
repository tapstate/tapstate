package io.tapstate.adapters.pdk;

import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.value.TapValue;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.ValidationError;
import io.tapstate.core.validation.ValidationKey;
import io.tapstate.core.validation.ValidationKeyBinding;
import io.tapstate.core.validation.ValidationValues;
import io.tapstate.spi.store.ValidationRowCursor;
import io.tapstate.spi.store.ValidationReadHandle;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.assertj.core.api.Assertions.*;

class PdkValidationSessionTest {
    private static final ValidationValues.Limits LIMITS = new ValidationValues.Limits(8192, 100, 12);
    @TempDir static Path fixtureDirectory;
    private static ConnectorRef artifact;
    private final ExecutorService decodeIo = Executors.newSingleThreadExecutor(
            runnable -> new Thread(runnable, "validation-decode-fixture"));

    @AfterEach void closeDecoder() { decodeIo.close(); }

    @Test void relationWindowCapsTheDriverWithoutRelaxingAnExistingSmallerLimit() {
        var ref = new ConnectorRef(List.of(), "io.tapdata.connector.postgres.PostgresConnector", null, null);
        var connection = new io.tapstate.spi.store.ConnectionConfig("input", "postgres", Map.of("extParams", "?ssl=true"));
        var full = PdkValidationReads.boundedConnection(connection, ref);
        var child = PdkValidationReads.boundedConnection(full, ref, PdkValidationReads.RELATION_RESULT_BYTES);
        assertThat(child.settings().get("extParams")).isEqualTo("?ssl=true&maxResultBuffer=8388608");
        assertThat(full.settings().get("extParams")).isEqualTo("?ssl=true&maxResultBuffer=16777216");
        var strict = new io.tapstate.spi.store.ConnectionConfig("input", "postgres", Map.of("extParams", "?maxResultBuffer=50000"));
        assertThat(PdkValidationReads.boundedConnection(strict, ref, PdkValidationReads.RELATION_RESULT_BYTES)
                .settings().get("extParams")).isEqualTo("?maxResultBuffer=50000");
    }

    @Test void nativeArrayValuesAreRefusedBeforeAnExpandingCodecCanReadThem(){
        var calls=new AtomicInteger();
        var nativeArray=(java.sql.Array)java.lang.reflect.Proxy.newProxyInstance(getClass().getClassLoader(),new Class<?>[]{java.sql.Array.class},
                (proxy,method,args)->{calls.incrementAndGet();throw new AssertionError("Native array must not be materialized");});
        assertThatThrownBy(()->PdkValidationSession.requireBoundedPostgresValues("postgres",Map.of("payload",nativeArray)))
                .isInstanceOfSatisfying(TapstateException.class,failure->assertThat(failure.code()).isEqualTo(ValidationError.RULE_UNSUPPORTED));
        assertThat(calls).hasValue(0);
        assertThatCode(()->PdkValidationSession.requireBoundedPostgresValues("postgres",Map.of("id",1L,"payload","text","bytes",new byte[]{1}))).doesNotThrowAnyException();
    }

    @BeforeAll static void connectorFixture() {
        Path jar = SyntheticJar.compileToJar(fixtureDirectory, "synthetic.ValidationQuery", """
                package synthetic;
                import io.tapdata.pdk.apis.TapConnector;
                import io.tapdata.pdk.apis.functions.ConnectorFunctions;
                import io.tapdata.entity.codec.TapCodecsRegistry;
                import io.tapdata.entity.schema.value.TapStringValue;
                import io.tapdata.pdk.apis.context.TapConnectionContext;
                import io.tapdata.pdk.apis.context.TapConnectorContext;
                import io.tapdata.pdk.apis.entity.ConnectionOptions;
                import io.tapdata.pdk.apis.entity.TestItem;
                import io.tapdata.pdk.apis.entity.FilterResults;
                import io.tapdata.pdk.apis.entity.SortOn;
                import io.tapdata.entity.schema.TapTable;
                import io.tapdata.entity.schema.TapField;
                import io.tapdata.entity.schema.type.TapNumber;
                import java.util.List;
                import java.util.Map;
                import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
                import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
                import java.util.concurrent.atomic.AtomicInteger;
                import java.util.concurrent.atomic.AtomicReference;
                import java.util.function.Consumer;
                public class ValidationQuery implements TapConnector {
                    private String tag;
                    private void loader() {
                        if (Thread.currentThread().getContextClassLoader() != getClass().getClassLoader())
                            throw new IllegalStateException("wrong connector loader");
                    }
                    private String mode(TapConnectionContext c) { return c.getConnectionConfig().getString("mode"); }
                    private void count(TapConnectionContext c, String key) {
                        ((AtomicInteger) c.getConnectionConfig().get(key)).incrementAndGet();
                    }
                    private void signal(TapConnectionContext c, String key) {
                        ((CountDownLatch) c.getConnectionConfig().get(key)).countDown();
                    }
                    public void registerCapabilities(ConnectorFunctions f, TapCodecsRegistry codecs) {
                        loader();
                        codecs.registerToTapValue(Integer.class, (value, model) -> {
                            loader();
                            if (!(model instanceof TapNumber)) throw new IllegalStateException("missing model");
                            return new TapStringValue(tag + ":" + (tag.equals("coalesce") && ((Integer)value) == 9 ? 7 : value));
                        });
                        f.supportQueryByAdvanceFilter((c, filter, table, consumer) -> {
                            loader(); count(c, "queries"); signal(c, "entered");
                            if (filter.getLimit() != null || filter.getSkip() != null
                                    || filter.getBatchSize() != 2 || filter.getSortOnList().size() != 1
                                    || !filter.getSortOnList().get(0).getKey().equals("id")
                                    || filter.getSortOnList().get(0).getSort() != SortOn.ASCENDING)
                                throw new IllegalStateException("wrong scan request");
                            if (mode(c).equals("query-failure") || mode(c).equals("fatal-cleanup")) throw new Exception("query failed first");
                            if (mode(c).equals("fatal-body")) throw new AssertionError("fatal query failed");
                            if (mode(c).equals("projection")) {
                                if (filter.getProjection() == null
                                        || !new java.util.HashSet<>(filter.getProjection().getIncludeFields())
                                            .equals(java.util.Set.of("id", "nullable", "absent")))
                                    throw new IllegalStateException("missing necessary-field projection");
                            } else if (mode(c).equals("empty-match")) {
                                if (filter.getMatch() != null) {
                                    FilterResults empty = new FilterResults(); empty.setResults(List.of());
                                    consumer.accept(empty); return;
                                }
                            } else if (!mode(c).equals("filtered-rows") && !mode(c).equals("lookup-tail-failure")
                                    && filter.getProjection() != null)
                                throw new IllegalStateException("unexpected full-row projection");
                            FilterResults result = new FilterResults();
                            Map<String, Object> row = new java.util.LinkedHashMap<>();
                            row.put("id", 7);
                            row.put("nullable", null);
                            if (mode(c).startsWith("number-")) {
                                row.put("amount", switch (mode(c)) {
                                    case "number-float" -> Float.valueOf("9007199254740993");
                                    case "number-exact" -> new java.math.BigDecimal("9007199254740993");
                                    case "number-custom" -> Integer.valueOf(7);
                                    default -> Double.valueOf("9007199254740993");
                                });
                            } else row.put("opaque", new Object());
                            result.setResults(mode(c).equals("filtered-rows")
                                    ? List.of(Map.of("id",1), Map.of("id",7), Map.of("id",8), Map.of("id",9)) : List.of(row));
                            if (mode(c).equals("callback-thread")) {
                                java.util.concurrent.CompletableFuture.runAsync(() -> consumer.accept(result)).get();
                            } else if ((mode(c).equals("swallow-callback") || mode(c).equals("swallow-then-throw") || mode(c).equals("swallow-then-fatal"))) {
                                try { consumer.accept(result); } catch (RuntimeException ignored) {}
                                if (mode(c).equals("swallow-then-throw")) throw new Exception("later query failure");
                                if (mode(c).equals("swallow-then-fatal")) throw new AssertionError("fatal after callback");
                            } else if (mode(c).equals("many-batches")) {
                                for (int i = 0; i < 64; i++) consumer.accept(result);
                            } else consumer.accept(result);
                            if (mode(c).equals("lookup-tail-failure")) {
                                while (!((CountDownLatch)c.getConnectionConfig().get("release")).await(10, TimeUnit.MILLISECONDS)) {}
                                throw new Exception("lookup tail failed");
                            }
                            if (mode(c).startsWith("query-cleanup-")) {
                                signal(c,"cleanupEntered");boolean released=false;
                                while(!released)try{released=((CountDownLatch)c.getConnectionConfig().get("release")).await(10,TimeUnit.MILLISECONDS);}
                                    catch(InterruptedException ignored){}
                                if(((AtomicInteger)c.getConnectionConfig().get("stops")).get()!=0)
                                    throw new java.sql.SQLException("connection closed before original result cleanup");
                                count(c,"resultSetsClosed");
                                if(mode(c).equals("query-cleanup-error"))throw new java.sql.SQLException("independent original query failure");
                            }
                            if (mode(c).equals("block-query"))
                                ((CountDownLatch) c.getConnectionConfig().get("release")).await();
                            if (mode(c).equals("abandon")) Thread.currentThread().interrupt();
                        });
                    }
                    public void init(TapConnectionContext c) throws Exception {
                        loader(); count(c, "inits"); tag = c.getConnectionConfig().getString("tag");
                        TapConnectorContext context = (TapConnectorContext)c;
                        if (context.getStateMap().putIfAbsent("private", tag) != null
                                || context.getGlobalStateMap().putIfAbsent("private", tag) != null)
                            throw new IllegalStateException("borrowed notes");
                        if (mode(c).equals("block-init")) {
                            signal(c, "entered");
                            while (!((CountDownLatch)c.getConnectionConfig().get("release")).await(10, TimeUnit.MILLISECONDS)) {}
                        }
                        if (mode(c).equals("held-init")) {
                            signal(c, "entered"); boolean released = false;
                            while (!released) try {
                                released = ((CountDownLatch)c.getConnectionConfig().get("release")).await(10, TimeUnit.MILLISECONDS);
                            } catch (InterruptedException ignored) {}
                        }
                    }
                    public void stop(TapConnectionContext c) {
                        loader(); count(c, "stops");
                        if (!mode(c).equals("held-init")&&!mode(c).startsWith("query-cleanup-")) signal(c, "release");
                        if (Thread.currentThread().isInterrupted()) count(c, "interruptedStops");
                        if (mode(c).equals("fatal-cleanup") && ((AtomicInteger)c.getConnectionConfig().get("stops")).get() == 1)
                            throw new AssertionError("fatal cleanup failed");
                        if ((mode(c).equals("query-failure") || mode(c).equals("stop-failure") || mode(c).equals("stop-retry") || mode(c).equals("fatal-body"))
                                && ((AtomicInteger)c.getConnectionConfig().get("stops")).get() == 1
                                || mode(c).equals("stop-retry-twice") && ((AtomicInteger)c.getConnectionConfig().get("stops")).get() <= 2)
                            throw new IllegalStateException("cleanup failed");
                    }
                    public void discoverSchema(TapConnectionContext c, List<String> names, int limit,
                            Consumer<List<TapTable>> consumer) {
                        loader(); count(c, "discoveries");
                        if (!names.equals(List.of("records")) || limit != 2)
                            throw new IllegalStateException("unbounded discovery");
                        ((AtomicReference<Consumer<List<TapTable>>>)c.getConnectionConfig().get("discovery")).set(consumer);
                        TapTable table = new TapTable("records");
                        table.add(new TapField("id", "integer").tapType(new TapNumber()));
                        table.add(new TapField("nullable", "unknown"));
                        table.add(new TapField("absent", "unknown"));
                        if (mode(c).startsWith("number-")) {
                            boolean fixed = !mode(c).equals("number-approximate");
                            table.add(new TapField("amount", fixed ? "decimal(34,9)" : "double")
                                    .tapType(new TapNumber().fixed(fixed).precision(34).scale(9)));
                        } else table.add(new TapField("opaque", "unavailable-driver-type"));
                        if (mode(c).equals("null-fields")) table.setNameFieldMap(null);
                        consumer.accept(List.of(table));
                        if (mode(c).equals("duplicate-model")) {
                            try { consumer.accept(List.of(table)); } catch (RuntimeException ignored) {}
                        }
                    }
                    public ConnectionOptions connectionTest(TapConnectionContext c, Consumer<TestItem> s) {
                        return ConnectionOptions.create();
                    }
                    public int tableCount(TapConnectionContext c) { return 1; }
                }
                """);
        artifact = new ConnectorRef(List.of(jar), "synthetic.ValidationQuery", "2.0.8", null);
    }

    @Test void necessaryFieldProjectionSkipsUnusedModelsAndPayloadsWithoutInventingMissingValues() {
        var probe = new Probe("project", "projection");
        var requested = new java.util.ArrayList<>(List.of("id", "nullable", "absent"));
        var scan = new PdkValidationSession.Scan("records", List.of("id"), requested, 2);
        requested.clear();
        try (var io = Executors.newSingleThreadExecutor();
             var cursor = PdkValidationSession.scan("fixture", artifact, probe.settings(), "binding", scan,
                     (model, codecs) -> {
                         assertThat(model.getNameFieldMap()).containsOnlyKeys("id", "nullable", "absent");
                         return row -> {
                             assertThat(row).containsOnlyKeys("id", "nullable").containsEntry("nullable", null);
                             assertThat(row).doesNotContainKey("absent");
                             assertThatThrownBy(() -> row.put("id", 8)).isInstanceOf(UnsupportedOperationException.class);
                             return ValidationValues.ownRow(row, LIMITS);
                         };
                     }, () -> { }, io, decodeIo, 1, LIMITS)) {
            try (var row = cursor.next().orElseThrow()) {
                assertThat(row.values().fields()).containsOnlyKeys("id", "nullable");
                assertThat(row.values().fields().get("id")).isEqualTo(7);
            }
            assertThat(cursor.next()).isEmpty();
        }
        assertThat(probe.queries).hasValue(1);
    }

    @Test void portableMetadataUsesItsOwnSessionAndNeverCallsTheBusinessQuery() throws Exception {
        var probe = new Probe("metadata", "normal");
        var retained = hashedArtifact();
        var connection = new io.tapstate.spi.store.ConnectionConfig("input", "fixture", probe.settings());
        try (var io = Executors.newSingleThreadExecutor();
             var metadata = PdkValidationReads.inspect(connection, retained, "c".repeat(64), "records", List.of("id"),
                     () -> {}, io, decodeIo, LIMITS)) {
            var result = metadata.result();
            assertThat(result.model().name()).isEqualTo("records");
            assertThat(result.model().fields()).extracting(field -> field.name()).containsExactly("id");
            assertThat(result.binding().modelVersion()).startsWith("pdk-validation-model-v1:");
            assertThat(result.binding().codecBinding()).startsWith("pdk-validation-codecs-v2:");
            metadata.close();
            metadata.workersExited().toCompletableFuture().get(3, TimeUnit.SECONDS);
            metadata.rowsReleased().toCompletableFuture().get(3, TimeUnit.SECONDS);
            metadata.cleanupCompleted().toCompletableFuture().get(3, TimeUnit.SECONDS);
        }
        assertThat(probe.inits).hasValue(1); assertThat(probe.discoveries).hasValue(1);
        assertThat(probe.queries).hasValue(0); assertThat(probe.stops.get()).isGreaterThanOrEqualTo(1);
    }

    private PdkValidationReads.PreparedScan direct(Probe probe, ExecutorService io) throws Exception {
        return new PdkValidationReads.PreparedScan(
                new io.tapstate.spi.store.ConnectionConfig("input", "fixture", probe.settings()),
                hashedArtifact(), "c".repeat(64), "records", List.of("id"), PdkValidationReads.ModelScope.STRUCTURAL,
                () -> {}, io, decodeIo, 2, LIMITS);
    }

    @Test @org.junit.jupiter.api.Timeout(15)
    void bothScansDiscoverBeforeDemandAndQueryUsingTheirOwnOriginalSession() throws Exception {
        var source = new Probe("left", "filtered-rows");
        var target = new Probe("right", "filtered-rows");
        var keys = List.of(new ValidationKeyBinding.Component(List.of("id"), ValidationKey.Kind.EXACT_NUMBER,
                java.util.Set.of("exact-number")));
        try (var io = Executors.newFixedThreadPool(2); var left = direct(source, io); var right = direct(target, io)) {
            left.discover();
            right.discover();
            assertThat(right.metadata().binding()).isEqualTo(left.metadata().binding());
            left.confirm(keys);
            right.confirm(keys);
            assertThat(source.queries).hasValue(0);
            assertThat(target.queries).hasValue(0);
            for (var scan : List.of(left, right)) {
                int count = 0;
                while (true) {
                    var item = scan.next();
                    if (item.isEmpty()) break;
                    try (var row = item.orElseThrow()) {
                        assertThat(row.values().fields()).containsKey("id");
                        count++;
                    }
                }
                assertThat(count).isEqualTo(4);
                if (scan == left) assertThat(target.queries).hasValue(0);
            }
        }
        for (var probe : List.of(source, target)) {
            assertThat(probe.inits).hasValue(1);
            assertThat(probe.discoveries).hasValue(1);
            assertThat(probe.queries).hasValue(1);
            assertThat(probe.stops.get()).isPositive();
        }
    }

    @Test @org.junit.jupiter.api.Timeout(15)
    void rejectedPeerKeyLeavesPreparedSourceUnreadAndBothSessionsReleasable() throws Exception {
        var source = new Probe("left", "normal");
        var target = new Probe("right", "normal");
        try (var io = Executors.newFixedThreadPool(2); var left = direct(source, io); var right = direct(target, io)) {
            left.discover();
            right.discover();
            left.metadata();
            right.metadata();
            left.confirm(List.of(new ValidationKeyBinding.Component(List.of("id"), ValidationKey.Kind.EXACT_NUMBER,
                    java.util.Set.of("exact-number"))));
            assertThatThrownBy(() -> right.confirm(List.of(new ValidationKeyBinding.Component(
                    List.of("id"), ValidationKey.Kind.TEXT, java.util.Set.of("object-id")))))
                    .isInstanceOfSatisfying(TapstateException.class, error -> assertThat(error.code()).isEqualTo(ValidationError.RULE_UNSUPPORTED));
            for (var scan : List.of(left, right)) {
                scan.close();
                scan.workersExited().handle((unused, failure) -> true).toCompletableFuture().get(3, TimeUnit.SECONDS);
                scan.rowsReleased().toCompletableFuture().get(3, TimeUnit.SECONDS);
                scan.cleanupCompleted().toCompletableFuture().get(3, TimeUnit.SECONDS);
            }
        }
        assertThat(source.queries).hasValue(0);
        assertThat(target.queries).hasValue(0);
    }

    @Test @org.junit.jupiter.api.Timeout(15)
    void closingDuringKeyAdmissionReleasesTheWorkerWithoutDemand() throws Exception {
        var probe = new Probe("waiting", "normal");
        try (var io = Executors.newSingleThreadExecutor(); var scan = direct(probe, io)) {
            scan.discover();
            scan.metadata();
            scan.close();
            scan.workersExited().handle((ignored, failure) -> true).toCompletableFuture().get(3, TimeUnit.SECONDS);
            scan.rowsReleased().toCompletableFuture().get(3, TimeUnit.SECONDS);
            scan.cleanupCompleted().toCompletableFuture().get(3, TimeUnit.SECONDS);
            assertThat(probe.queries).hasValue(0);
            assertThat(probe.stops.get()).isPositive();
        }
    }

    @Test @org.junit.jupiter.api.Timeout(15)
    void rejectedDiscoveryNeverInitializesOrLeaksAReader() throws Exception {
        var probe = new Probe("rejected", "normal");
        try (var io = Executors.newSingleThreadExecutor(); var scan = direct(probe, io)) {
            io.shutdown();
            assertThatThrownBy(scan::discover).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(ValidationError.READ_FAILED));
            scan.close();
            scan.workersExited().toCompletableFuture().get(3, TimeUnit.SECONDS);
            scan.rowsReleased().toCompletableFuture().get(3, TimeUnit.SECONDS);
            scan.cleanupCompleted().toCompletableFuture().get(3, TimeUnit.SECONDS);
            assertThat(probe.inits).hasValue(0);
            assertThat(probe.queries).hasValue(0);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"number-float", "number-double", "number-exact", "number-approximate",
            "number-custom", "number-legacy"})
    void declaredExactColumnsCannotSilentlyCompareRoundedDriverValues(String mode) throws Exception {
        var probe = new Probe("native", mode);
        var connection = new io.tapstate.spi.store.ConnectionConfig("input", "fixture", probe.settings());
        var retained = hashedArtifact();
        var scope = mode.equals("number-legacy") ? PdkValidationReads.ModelScope.LEGACY
                : PdkValidationReads.ModelScope.STRUCTURAL;
        var keys = List.of(new ValidationKeyBinding.Component(List.of("id"), ValidationKey.Kind.EXACT_NUMBER,
                java.util.Set.of("exact-number")));
        try (var io = Executors.newSingleThreadExecutor()) {
            PdkValidationReads.Binding binding;
            try (var metadata = PdkValidationReads.inspect(connection, retained, "c".repeat(64), "records",
                    List.of(), scope, () -> {}, io, decodeIo, LIMITS)) {
                binding = metadata.result().binding();
            }
            assertThat(probe.queries).hasValue(0);
            try (var scan = PdkValidationReads.scan(connection, retained, "c".repeat(64), "records", binding,
                    keys, true, () -> {}, io, decodeIo, 2, LIMITS)) {
                if (mode.equals("number-float") || mode.equals("number-double")) {
                    assertThatThrownBy(scan::next).isInstanceOfSatisfying(TapstateException.class, error -> {
                        assertThat(error.code()).isEqualTo(ValidationError.CODEC_VALUE_UNAVAILABLE);
                        assertThat(error.args()).containsEntry("field", "amount").containsEntry("connector", "fixture");
                    });
                } else {
                    try (var row = scan.next().orElseThrow()) {
                        var amount = (ValidationValues.Typed) row.values().fields().get("amount");
                        switch (mode) {
                            case "number-exact" -> assertThat(amount.value()).isEqualTo(new java.math.BigDecimal("9007199254740993"));
                            case "number-custom" -> assertThat(amount.value()).isEqualTo("native:7");
                            default -> assertThat(amount.logicalType()).isEqualTo("float64");
                        }
                    }
                    assertThat(scan.next()).isEmpty();
                }
            }
        }
        assertThat(probe.queries).hasValue(1);
    }

    @Test void aSavedModelMismatchIsRejectedBeforeAnyBusinessQuery() throws Exception {
        var probe = new Probe("changed", "normal");
        var connection = new io.tapstate.spi.store.ConnectionConfig("input", "fixture", probe.settings());
        var keys = List.of(new io.tapstate.core.validation.ValidationKeyBinding.Component(List.of("id"),
                io.tapstate.core.validation.ValidationKey.Kind.EXACT_NUMBER, java.util.Set.of("exact-number")));
        try (var io = Executors.newSingleThreadExecutor();
             var cursor = PdkValidationReads.scan(connection, hashedArtifact(), "c".repeat(64), "records",
                     new PdkValidationReads.Binding("stale-model", "stale-codec"), keys, false,
                     () -> {}, io, decodeIo, 2, LIMITS)) {
            assertCode(cursor, ValidationError.INVALID_CONTRACT);
        }
        assertThat(probe.queries).hasValue(0);
    }

    @Test void aCustomKeyCodecCannotTurnAnUnprovedNativePredicateIntoAValidEmptyLookup() throws Exception {
        var probe = new Probe("custom-key", "empty-match");
        var connection = new io.tapstate.spi.store.ConnectionConfig("input", "fixture", probe.settings());
        var retained = hashedArtifact();
        var keys = List.of(new io.tapstate.core.validation.ValidationKeyBinding.Component(List.of("id"),
                io.tapstate.core.validation.ValidationKey.Kind.EXACT_NUMBER, java.util.Set.of("exact-number")));
        try (var io = Executors.newSingleThreadExecutor()) {
            final PdkValidationReads.Binding binding;
            try (var metadata = PdkValidationReads.inspect(connection, retained, "c".repeat(64), "records", List.of("id"),
                    () -> {}, io, decodeIo, LIMITS)) {
                binding = metadata.result().binding();
            }
            try (var lookup = PdkValidationReads.lookup(connection, retained, "c".repeat(64), "records", binding, keys,
                    new ValidationKey(List.of(ValidationKey.Part.number(8))),
                    false, () -> {}, io, decodeIo, 2, LIMITS)) {
                var failed = catchThrowable(lookup::next);
                assertThat(failed).isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(ValidationError.RULE_UNSUPPORTED));
                assertThat(catchThrowable(lookup::next)).isSameAs(failed);
            }
        }
        assertThat(probe.queries).hasValue(1);
    }

    @Test void anIndependentCompleteRereadMatchesTheCustomLogicalKeyWithoutGuessingItsInverse() throws Exception {
        var probe = new Probe("custom-key", "empty-match");
        var connection = new io.tapstate.spi.store.ConnectionConfig("input", "fixture", probe.settings());
        var retained = hashedArtifact();
        var keys = List.of(new ValidationKeyBinding.Component(List.of("id"),ValidationKey.Kind.TEXT,java.util.Set.of("text")));
        try (var io = Executors.newSingleThreadExecutor()) {
            final PdkValidationReads.Binding binding;
            try (var metadata = PdkValidationReads.inspect(connection, retained, "c".repeat(64), "records", List.of("id"),
                    () -> {}, io, decodeIo, LIMITS)) {
                binding = metadata.result().binding();
            }
            try (var lookup = PdkValidationReads.lookup(connection, retained, "c".repeat(64), "records", binding, keys,
                    new ValidationKey(List.of(ValidationKey.Part.text("custom-key:7"))),false,
                    () -> {}, io, decodeIo, 2, LIMITS)) {
                try (var row = lookup.next().orElseThrow()) {
                    var actual = (ValidationValues.Typed)row.values().fields().get("id");
                    assertThat(actual.value()).isEqualTo("custom-key:7");
                    assertThat(actual.conversionOrigin()).isEqualTo("custom");
                }
                assertThat(lookup.next()).isEmpty();
            }
        }
        assertThat(probe.queries).hasValue(1);
    }

    @Test void logicalLookupDeliveryOrdinalsRemainDenseAcrossSkippedAndCoalescedNativeRows() throws Exception {
        var probe = new Probe("coalesce", "filtered-rows");
        var connection = new io.tapstate.spi.store.ConnectionConfig("input", "fixture", probe.settings());
        var retained = hashedArtifact();
        var keys = List.of(new ValidationKeyBinding.Component(List.of("id"),ValidationKey.Kind.TEXT,java.util.Set.of("text")));
        try (var io = Executors.newSingleThreadExecutor()) {
            final PdkValidationReads.Binding binding;
            try (var metadata = PdkValidationReads.inspect(connection, retained, "c".repeat(64), "records", List.of("id"),
                    () -> {}, io, decodeIo, LIMITS)) {
                binding = metadata.result().binding();
            }
            try (var lookup = PdkValidationReads.lookup(connection, retained, "c".repeat(64), "records", binding, keys,
                    new ValidationKey(List.of(ValidationKey.Part.text("coalesce:7"))),false,
                    () -> {}, io, decodeIo, 2, LIMITS)) {
                for (long expected : List.of(0L, 1L)) {
                    try (var row = lookup.next().orElseThrow()) {assertThat(row.ordinal()).isEqualTo(expected);}
                }
                assertThat(lookup.next()).isEmpty();
            }
        }
        assertThat(probe.queries).hasValue(1);
    }

    @Test void aStartedSubmissionWithAnUnknownReplyKeepsItsObservableLifetimeHandle() throws Exception {
        var probe = new Probe("held", "held-init");
        var unknown = new IllegalStateException("fixture submission reply unknown");
        var keys = List.of(new ValidationKeyBinding.Component(List.of("id"),ValidationKey.Kind.EXACT_NUMBER,java.util.Set.of("exact-number")));
        var connection = new io.tapstate.spi.store.ConnectionConfig("input", "fixture", probe.settings());
        var io = new java.util.concurrent.ThreadPoolExecutor(1,1,0,TimeUnit.MILLISECONDS,new java.util.concurrent.LinkedBlockingQueue<>()) {
            @Override public void execute(Runnable command) {
                super.execute(command);
                try { assertThat(probe.entered.await(3,TimeUnit.SECONDS)).isTrue(); }
                catch (InterruptedException interrupted) {Thread.currentThread().interrupt();throw new AssertionError(interrupted);}
                throw unknown;
            }
        };
        try (io; var reader = PdkValidationReads.scan(connection,hashedArtifact(),"c".repeat(64),"records",
                new PdkValidationReads.Binding("unused-model","unused-codec"),keys,false,
                () -> {},io,decodeIo,2,LIMITS)) {
            try {
            assertThat(probe.inits).hasValue(0);
            assertThat(catchThrowable(reader::next)).isSameAs(unknown);
            assertThat(reader.workersExited().toCompletableFuture().isDone()).isFalse();
            assertThat(reader.rowsReleased().toCompletableFuture().isDone()).isTrue();
            assertThat(catchThrowable(reader::next)).isSameAs(unknown);
            probe.release.countDown();
            reader.workersExited().handle((ignored,failed)->null).toCompletableFuture().get(3,TimeUnit.SECONDS);
            assertThat(probe.queries).hasValue(0);
            } finally {probe.release.countDown();}
        }
    }

    @Test void aMatchedLogicalRowCannotHideAFailingNativeQueryTail() throws Exception {
        var probe = new Probe("tail", "lookup-tail-failure");
        var connection = new io.tapstate.spi.store.ConnectionConfig("input","fixture",probe.settings());
        var retained = hashedArtifact(); var tail = new CountDownLatch(1);
        var keys = List.of(new ValidationKeyBinding.Component(List.of("id"),ValidationKey.Kind.TEXT,java.util.Set.of("text")));
        try (var io = Executors.newSingleThreadExecutor()) {
            final PdkValidationReads.Binding binding;
            try (var metadata = PdkValidationReads.inspect(connection,retained,"c".repeat(64),"records",List.of("id"),
                    () -> {},io,decodeIo,LIMITS)) {binding=metadata.result().binding();}
            var controlled = new java.util.LinkedHashMap<>(probe.settings());controlled.put("release",tail);
            var actual = new io.tapstate.spi.store.ConnectionConfig("input","fixture",controlled);
            try (var lookup = PdkValidationReads.lookup(actual,retained,"c".repeat(64),"records",binding,keys,
                    new ValidationKey(List.of(ValidationKey.Part.text("tail:7"))),false,() -> {},io,decodeIo,2,LIMITS)) {
                try {
                    lookup.next().orElseThrow().close();tail.countDown();
                    var failed=catchThrowable(lookup::next);
                    assertThat(failed).isInstanceOfSatisfying(TapstateException.class,
                            error->assertThat(error.code()).isEqualTo(ValidationError.READ_FAILED));
                    assertThat(catchThrowable(lookup::next)).isSameAs(failed);
                } finally {tail.countDown();}
            }
        }
    }

    private static ConnectorRef hashedArtifact() throws Exception {
        var bytes = java.nio.file.Files.readAllBytes(artifact.classpath().getFirst());
        var hash = java.util.HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256").digest(bytes));
        return new ConnectorRef(artifact.classpath(), artifact.className(), artifact.pdkApiVersion(), artifact.requiredLevel(),
                artifact.spec(), hash, artifact.shareSafe());
    }

    @Test void fullRowReadKeepsExtraFieldsVisibleToAdmissionAndDecoder() {
        var probe = new Probe("full", "normal");
        try (var io = Executors.newSingleThreadExecutor();
             var cursor = scan(probe, io, (model, codecs) -> {
                 assertThat(model.getNameFieldMap()).containsKey("opaque");
                 return row -> {
                     assertThat(row).containsKeys("id", "opaque", "nullable");
                     return ValidationValues.ownRow(row, LIMITS);
                 };
             }, () -> { })) {
            assertCode(cursor, ValidationError.VALUE_TYPE_UNSUPPORTED);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aMissingFieldMapRejectsTheReadBeforeAnyQuery(boolean clearedDuringAdmission) {
        var probe = new Probe("fields", clearedDuringAdmission ? "normal" : "null-fields");
        var admissions = new AtomicInteger();
        try (var io = Executors.newSingleThreadExecutor();
             var cursor = scan(probe, io, (model, codecs) -> {
                 admissions.incrementAndGet();
                 model.setNameFieldMap(null);
                 return decoder(model, codecs);
             }, () -> {})) {
            assertCode(cursor, ValidationError.READ_PROTOCOL_VIOLATION);
        }
        assertThat(admissions).hasValue(clearedDuringAdmission ? 1 : 0);
        assertThat(probe.queries).hasValue(0);
        assertThat(probe.stops.get()).isPositive();
    }

    @Test void losingASortFieldDuringAdmissionPreventsTheQuery() {
        var probe = new Probe("changed", "normal");
        try (var io = Executors.newSingleThreadExecutor();
             var cursor = scan(probe, io, (model, codecs) -> {
                 var decoded = decoder(model, codecs);
                 var changed = new java.util.LinkedHashMap<>(model.getNameFieldMap());
                 assertThat(changed.remove("id")).isNotNull();
                 model.setNameFieldMap(changed);
                 return decoded;
             }, () -> {})) {
            assertCode(cursor, ValidationError.READ_PROTOCOL_VIOLATION);
        }
        assertThat(probe.queries).hasValue(0);
    }

    @Test @org.junit.jupiter.api.Timeout(15)
    void aMissingPreparedSortKeyIsVisibleToThePairBeforeConfirmation() throws Exception {
        var probe = new Probe("missing", "normal");
        try (var io = Executors.newSingleThreadExecutor();
             var scan = new PdkValidationReads.PreparedScan(
                     new io.tapstate.spi.store.ConnectionConfig("input", "fixture", probe.settings()),
                     hashedArtifact(), "c".repeat(64), "records", List.of("gone"), PdkValidationReads.ModelScope.STRUCTURAL,
                     () -> {}, io, decodeIo, 2, LIMITS)) {
            scan.discover();
            assertThat(scan.metadata().model().fields()).extracting(field -> field.name()).doesNotContain("gone");
            var key = new ValidationKeyBinding.Component(List.of("gone"), ValidationKey.Kind.EXACT_NUMBER,
                    java.util.Set.of("exact-number"));
            assertThatThrownBy(() -> scan.confirm(List.of(key))).isInstanceOfSatisfying(TapstateException.class, error -> {
                assertThat(error.code()).isEqualTo(ValidationError.RULE_UNSUPPORTED);
                assertThat(error.args()).containsEntry("field", "gone").containsEntry("rule", "key-model-unknown");
            });
        }
        assertThat(probe.queries).hasValue(0);
    }

    @Test void missingProjectedModelFieldFailsBeforeAdmissionOrQuery() {
        var probe = new Probe("missing", "normal");
        AtomicInteger admissions = new AtomicInteger();
        try (var io = Executors.newSingleThreadExecutor();
             var cursor = PdkValidationSession.scan("fixture", artifact, probe.settings(), "binding",
                     new PdkValidationSession.Scan("records", List.of("id"), List.of("id", "unknown"), 2),
                     (model, codecs) -> { admissions.incrementAndGet(); return decoder(model, codecs); },
                     () -> { }, io, decodeIo, 1, LIMITS)) {
            assertCode(cursor, ValidationError.READ_PROTOCOL_VIOLATION);
        }
        assertThat(admissions).hasValue(0);
        assertThat(probe.queries).hasValue(0);
    }

    @Test void invalidProjectionCannotDropPhysicalSortKeysOrAdmitDuplicateUnboundedFields() {
        for (List<String> projection : List.of(List.of("nullable"), List.of("id", "id"),
                List.of("id", " "), List.of("id", "x".repeat(513)),
                java.util.stream.IntStream.range(0, 4097).mapToObj(i -> "column" + i).toList())) {
            assertThatThrownBy(() -> new PdkValidationSession.Scan("records", List.of("id"), projection, 2))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test void independentSessionsOwnTheirNotesCodecsModelsAndOnlyTheirCancellation() throws Exception {
        var a = new Probe("a", "block-query");
        var b = new Probe("b", "block-query");
        try (var io = Executors.newFixedThreadPool(2);
             var first = scan(a, io); var second = scan(b, io)) {
            assertThat(value(first)).isEqualTo("a:7");
            assertThat(value(second)).isEqualTo("b:7");
            first.close();
            assertThat(a.release.await(3, TimeUnit.SECONDS)).isTrue();
            assertThat(b.stops).hasValue(0);
            b.release.countDown();
            assertThat(second.next()).isEmpty();
            assertThat(b.stops).hasValue(1);
            assertThat(a.inits).hasValue(1);
            assertThat(b.inits).hasValue(1);
            assertThat(a.discoveries).hasValue(1);
            assertThat(b.discoveries).hasValue(1);
        }
    }

    @Test void joinedConnectorCallbackStillDecodesOnAdmittedIoUnderTheConnectorLoader() {
        var probe = new Probe("off-thread", "callback-thread");
        try (var io = Executors.newSingleThreadExecutor(); var cursor = scan(probe, io)) {
            assertThatCode(() -> {
                assertThat(value(cursor)).isEqualTo("off-thread:7");
                assertThat(cursor.next()).isEmpty();
            }).doesNotThrowAnyException();
        }
    }

    @Test void successfulCompletionStopsItsHandleBeforeEofAndNeverReusesIt() {
        var probe = new Probe("read", "normal");
        try (var io = Executors.newSingleThreadExecutor()) {
            for (int i = 0; i < 2; i++) {
                try (var cursor = scan(probe, io)) {
                    assertThat(value(cursor)).isEqualTo("read:7");
                    assertThat(cursor.next()).isEmpty();
                    assertThat(probe.stops).hasValue(i + 1);
                }
            }
        }
        assertThat(probe.queries).hasValue(2);
        assertThat(probe.inits).hasValue(2);
    }

    @Test void cancellationDuringInitializationCannotStartDiscoveryOrQuery() throws Exception {
        var probe = new Probe("init", "block-init");
        try (var io = Executors.newSingleThreadExecutor(); var cursor = scan(probe, io)) {
            assertThat(probe.entered.await(3, TimeUnit.SECONDS)).isTrue();
            cursor.close();
            io.submit(() -> { }).get(3, TimeUnit.SECONDS);
            assertThat(probe.queries).hasValue(0);
            assertThat(probe.discoveries).hasValue(0);
            assertThat(probe.stops.get()).isGreaterThanOrEqualTo(1);
            assertCode(cursor, ValidationError.READ_CANCELLED);
        }
    }

    @Test void cancelledQueuedReadNeverConstructsOrInitializesAConnector() throws Exception {
        var probe = new Probe("queued", "normal");
        CountDownLatch releaseWorker = new CountDownLatch(1);
        try (var io = Executors.newSingleThreadExecutor()) {
            var occupied = io.submit(() -> { releaseWorker.await(); return null; });
            try (var cursor = scan(probe, io)) { cursor.close(); }
            finally { releaseWorker.countDown(); }
            occupied.get(3, TimeUnit.SECONDS);
            io.submit(() -> { }).get(3, TimeUnit.SECONDS);
            assertThat(probe.inits).hasValue(0);
            assertThat(probe.queries).hasValue(0);
        }
    }

    @Test void rejectedDecodeExecutorIsCodedEvenWhenTheConnectorSwallowsTheCallbackFailure() {
        decodeIo.shutdownNow();
        var probe = new Probe("rejected", "swallow-callback");
        try (var io = Executors.newSingleThreadExecutor(); var cursor = scan(probe, io)) {
            assertCode(cursor, ValidationError.READ_FAILED);
        }
    }

    @Test void laterQueryFailureDoesNotReplaceAnEarlierDispatchFailure() throws Exception {
        decodeIo.shutdownNow();
        var probe = new Probe("first-cause", "swallow-then-throw");
        try (var io = Executors.newSingleThreadExecutor(); var cursor = scan(probe, io)) {
            io.submit(() -> { }).get(3, TimeUnit.SECONDS);
            assertThatThrownBy(cursor::next).isInstanceOfSatisfying(TapstateException.class, failure -> {
                assertThat(failure.code()).isEqualTo(ValidationError.READ_FAILED);
                assertThat(failure.getCause()).isInstanceOf(java.util.concurrent.RejectedExecutionException.class);
                assertThat(failure.getSuppressed()).hasSize(1);
                assertThat(failure.getSuppressed()[0].getCause()).hasMessage("later query failure");
            });
        }
    }

    @Test void ordinaryFailureCannotHideALaterFatalError() throws Exception {
        decodeIo.shutdownNow();
        var probe = new Probe("fatal", "swallow-then-fatal");
        try (var io = Executors.newSingleThreadExecutor(); var cursor = scan(probe, io)) {
            io.submit(() -> { }).get(3, TimeUnit.SECONDS);
            assertThatThrownBy(cursor::next).isInstanceOfSatisfying(AssertionError.class, fatal -> {
                assertThat(fatal).hasMessage("fatal after callback");
                assertThat(fatal.getSuppressed()).isNotEmpty();
                assertThat(fatal.getSuppressed()[0].getCause()).isInstanceOf(java.util.concurrent.RejectedExecutionException.class);
            });
        }
    }

    @Test void closeInterruptsAnActiveDecodeAndKeepsTheReadCancelled() throws Exception {
        var probe = new Probe("decoding", "normal");
        CountDownLatch decoding = new CountDownLatch(1);
        CountDownLatch released = new CountDownLatch(1);
        try (var io = Executors.newSingleThreadExecutor();
             var cursor = scan(probe, io, (model, codecs) -> row -> {
                 decoding.countDown();
                 try { released.await(); }
                 catch (InterruptedException cancelled) { Thread.currentThread().interrupt(); }
                 return ValidationValues.ownRow(row, LIMITS);
             }, () -> { })) {
            try {
                assertThat(decoding.await(3, TimeUnit.SECONDS)).isTrue();
                cursor.close();
                io.submit(() -> { }).get(3, TimeUnit.SECONDS);
                decodeIo.submit(() -> { }).get(3, TimeUnit.SECONDS);
                assertCode(cursor, ValidationError.READ_CANCELLED);
                assertThat(probe.stops.get()).isGreaterThanOrEqualTo(1);
            } finally { released.countDown(); }
        }
    }

    @Test void workerExitWaitsForAnInterruptIgnoringDecoderAndRetainsItsLateFatalError() throws Exception {
        for (boolean fatal : List.of(false, true)) {
            var probe = new Probe("late-decode", "normal");
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var releasedReservations = new AtomicInteger();
            var late = new AssertionError("late decoder failure");
            try (var io = Executors.newSingleThreadExecutor();
                 var cursor = (ValidationReadHandle)scan(probe, io, (model, codecs) -> row -> {
                     entered.countDown(); uninterruptibly(release);
                     if (fatal) throw late;
                     return ValidationValues.ownRow(Map.of("id", 7), LIMITS);
                 }, () -> {})) {
                try {
                    cursor.workersExited().whenComplete((ignored, error) -> releasedReservations.incrementAndGet());
                    assertThat(entered.await(3, TimeUnit.SECONDS)).isTrue();
                    cursor.close();
                    io.submit(() -> {}).get(3, TimeUnit.SECONDS);
                    assertThat(cursor.workersExited().toCompletableFuture().isDone()).isFalse();
                    assertThat(cursor.rowsReleased().toCompletableFuture().isDone()).isFalse();
                    assertThat(releasedReservations).hasValue(0);
                    var detached = cursor.workersExited().toCompletableFuture();
                    detached.complete(null);
                    assertThat(cursor.workersExited().toCompletableFuture().isDone()).isFalse();
                    release.countDown(); decodeIo.submit(() -> {}).get(3, TimeUnit.SECONDS);
                    assertThatThrownBy(() -> cursor.workersExited().toCompletableFuture().get(3, TimeUnit.SECONDS))
                            .isInstanceOfSatisfying(java.util.concurrent.ExecutionException.class, error -> {
                                if (fatal) assertThat(error.getCause()).isSameAs(late);
                                else assertThat(error.getCause()).isInstanceOfSatisfying(TapstateException.class,
                                        stopped -> assertThat(stopped.code()).isEqualTo(ValidationError.READ_CANCELLED));
                            });
                    assertThat(releasedReservations).hasValue(1);
                    assertThat(cursor.rowsReleased().toCompletableFuture().get(3, TimeUnit.SECONDS)).isNull();
                    if (fatal) assertThatThrownBy(cursor::next).isSameAs(late);
                } finally { release.countDown(); }
            }
        }
    }

    @Test void serialBatchesRetireTheirDecodeActivityBeforeAdmittingTheNextBatch() throws Exception {
        var probe = new Probe("batches", "many-batches");
        try (var io = Executors.newSingleThreadExecutor(); var cursor = (ValidationReadHandle)scan(probe, io)) {
            int rows = 0;
            while (true) {
                var next = cursor.next();
                if (next.isEmpty()) break;
                try (var row = next.orElseThrow()) { assertThat(row.ordinal()).isEqualTo(rows++); }
            }
            assertThat(rows).isEqualTo(64);
            cursor.close();
            assertThat(cursor.workersExited().toCompletableFuture().get(3, TimeUnit.SECONDS)).isNull();
        }
    }

    private static void uninterruptibly(CountDownLatch latch) {
        while (true) {
            try { if (!latch.await(3, TimeUnit.SECONDS)) throw new AssertionError("fixture timed out"); return; }
            catch (InterruptedException ignored) { }
        }
    }

    @Test void modelAdmissionRunsBeforeBusinessReadsAndFailureStillStopsTheHandle() {
        var probe = new Probe("admit", "normal");
        var refusal = new TapstateException(ValidationError.VALUE_TYPE_UNSUPPORTED, Map.of("type", "fixture"), null);
        try (var io = Executors.newSingleThreadExecutor();
             var cursor = scan(probe, io, (model, codecs) -> { throw refusal; }, () -> { })) {
            assertThatThrownBy(cursor::next).isSameAs(refusal);
            assertThat(probe.queries).hasValue(0);
            assertThat(probe.stops.get()).isGreaterThanOrEqualTo(1);
        }
    }

    @Test void authorityLossAfterAdmissionPreventsTheQuery() {
        var probe = new Probe("auth", "normal");
        AtomicBoolean authorized = new AtomicBoolean(true);
        try (var io = Executors.newSingleThreadExecutor();
             var cursor = scan(probe, io, (model, codecs) -> {
                 authorized.set(false); return decoder(model, codecs);
             }, () -> {
                 if (!authorized.get()) throw new TapstateException(ValidationError.OWNER_NOT_AUTHORIZED,
                         Map.of("pipeline", "pipeline"), null);
             })) {
            assertCode(cursor, ValidationError.OWNER_NOT_AUTHORIZED);
            assertThat(probe.queries).hasValue(0);
        }
    }

    @Test void swallowedDuplicateModelCallbackCannotBecomeASuccessfulRead() {
        var probe = new Probe("duplicate", "duplicate-model");
        try (var io = Executors.newSingleThreadExecutor(); var cursor = scan(probe, io)) {
            assertCode(cursor, ValidationError.READ_PROTOCOL_VIOLATION);
            assertThat(probe.queries).hasValue(0);
        }
    }

    @Test void lateDiscoveryCallbackPermanentlyInvalidatesTheRead() {
        var probe = new Probe("late", "normal");
        try (var io = Executors.newSingleThreadExecutor(); var cursor = scan(probe, io)) {
            value(cursor);
            assertThat(cursor.next()).isEmpty();
            assertThatThrownBy(() -> probe.discovery.get().accept(List.of(new TapTable("records"))))
                    .isInstanceOf(TapstateException.class);
            assertCode(cursor, ValidationError.READ_PROTOCOL_VIOLATION);
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings={"fatal-cleanup","fatal-body"})
    void fatalFailureDominatesTheOtherPhaseWithoutLosingCleanupOwnership(String mode)throws Exception{
        var probe=new Probe("dual-failure",mode);
        try(var io=Executors.newSingleThreadExecutor();var cursor=scan(probe,io)){
            io.submit(()->{}).get(3,TimeUnit.SECONDS);
            var failure=catchThrowable(cursor::next);
            assertThat(failure).isInstanceOf(AssertionError.class).hasMessage(mode.equals("fatal-cleanup")?"fatal cleanup failed":"fatal query failed");
            assertThat(failure.getSuppressed()).anySatisfy(context->assertThat(context).isInstanceOf(TapstateException.class));
            var handle=(ValidationReadHandle)cursor;
            assertThat(handle.workersExited().toCompletableFuture()).isCompletedExceptionally();
            assertThat(PdkValidationReads.cleanupCompleted(handle).toCompletableFuture()).isNotDone();
            cursor.close();PdkValidationReads.cleanupCompleted(handle).toCompletableFuture().get(3,TimeUnit.SECONDS);
        }
    }
    @Test void queryFailureRemainsPrimaryWhenCleanupAlsoFails() throws Exception {
        var probe = new Probe("fail", "query-failure");
        try (var io = Executors.newSingleThreadExecutor(); var cursor = scan(probe, io)) {
            io.submit(() -> { }).get(3, TimeUnit.SECONDS);
            assertThatThrownBy(cursor::next).isInstanceOfSatisfying(TapstateException.class, failure -> {
                assertThat(failure.code()).isEqualTo(ValidationError.READ_FAILED);
                assertThat(failure.getCause()).hasMessage("query failed first");
                assertThat(failure.getSuppressed()).hasSize(1);
                assertThat(failure.getSuppressed()[0].getCause()).hasMessage("cleanup failed");
            });
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
    void cancellationUnwindsOriginalQueryResourcesBeforePluginStop(boolean independentFailure)throws Exception{
        var probe=new Probe("ordered-cleanup",independentFailure?"query-cleanup-error":"query-cleanup-normal");
        try(var io=Executors.newSingleThreadExecutor();var cursor=scan(probe,io)){
            value(cursor);assertThat(probe.cleanupEntered.await(3,TimeUnit.SECONDS)).isTrue();var handle=(ValidationReadHandle)cursor;
            try{
                cursor.close();
                assertThat(handle.workersExited().toCompletableFuture()).isNotDone();assertThat(PdkValidationReads.cleanupCompleted(handle).toCompletableFuture()).isNotDone();
                assertThat(probe.stops).as("Plugin disconnect cannot race the original ResultSet cleanup").hasValue(0);
            }finally{probe.release.countDown();}
            Throwable failure=handle.workersExited().handle((ignored,failed)->failed).toCompletableFuture().get(3,TimeUnit.SECONDS);
            PdkValidationReads.cleanupCompleted(handle).toCompletableFuture().get(3,TimeUnit.SECONDS);
            assertThat(probe.resultSetsClosed).hasValue(1);assertThat(probe.stops).hasValue(1);
            if(independentFailure)assertThat(failure).isNotNull().hasStackTraceContaining("independent original query failure");
            else{
                if(failure instanceof java.util.concurrent.CompletionException&&failure.getCause()!=null)failure=failure.getCause();
                assertThat(failure).isInstanceOfSatisfying(TapstateException.class,cancelled->assertThat(cancelled.code()).isEqualTo(ValidationError.READ_CANCELLED));
                var text=new java.io.StringWriter();failure.printStackTrace(new java.io.PrintWriter(text));assertThat(text.toString()).doesNotContain("connection closed before original result cleanup");
            }
        }finally{probe.release.countDown();}
    }

    @Test void failedCleanupRetainsTheSameNativeHandleUntilRetrySucceeds() throws Exception {
        var probe = new Probe("retry", "stop-retry");
        try (var io = Executors.newSingleThreadExecutor()) {
            var cursor = (ValidationReadHandle) scan(probe, io);
            assertThatThrownBy(() -> {
                while (true) {
                    var next = cursor.next();
                    if (next.isEmpty()) break;
                    next.orElseThrow().close();
                }
            }).isInstanceOf(TapstateException.class);
            io.submit(() -> {}).get(3, TimeUnit.SECONDS);
            assertThat(cursor.workersExited().toCompletableFuture()).isCompletedExceptionally();
            assertThat(probe.inits).hasValue(1);
            assertThat(probe.stops).hasValue(1);
            assertThat(PdkValidationReads.cleanupCompleted(cursor).toCompletableFuture()).isNotDone();
            cursor.close();
            assertThat(PdkValidationReads.cleanupCompleted(cursor).toCompletableFuture()).isCompleted();
            assertThat(probe.stops).hasValue(2);
            assertThat(probe.inits).hasValue(1);
            cursor.close();
            assertThat(probe.stops).hasValue(2);
        }
    }

    @ParameterizedTest(name = "worker exits before the error handler: {0}")
    @ValueSource(booleans = {false, true})
    void portableMetadataRetainsItsNativeCleanupReceiptAcrossFailure(boolean workerExitsFirst) throws Exception {
        var probe = new Probe("metadata-retry", "stop-retry-twice");
        var connection = new io.tapstate.spi.store.ConnectionConfig("input", "fixture", probe.settings());
        try (var io = metadataQueryExecutor(workerExitsFirst)) {
            var callerHasActivityLock = new CompletableFuture<Void>();
            PdkValidationReads.MetadataRead metadata;
            Throwable readFailure;
            try {
                // Queue the barrier ahead of any cursor work in the caller-first executor.
                if (!workerExitsFirst) io.execute(callerHasActivityLock::join);
                metadata = PdkValidationReads.inspect(connection, hashedArtifact(), "c".repeat(64), "records", List.of("id"),
                        () -> {}, io, decodeIo, LIMITS);
                if (workerExitsFirst) {
                    readFailure = catchThrowable(metadata::result);
                } else {
                    synchronized (metadataActivityLock(metadata)) {
                        callerHasActivityLock.complete(null);
                        readFailure = catchThrowable(metadata::result);
                    }
                }
            } finally {
                callerHasActivityLock.complete(null);
            }
            assertThat(readFailure).isInstanceOfSatisfying(TapstateException.class, failure -> {
                assertThat(failure.code()).isEqualTo(ValidationError.READ_FAILED);
                assertThat(failure).hasCauseInstanceOf(IllegalStateException.class);
                assertThat(failure.getCause()).hasMessage("cleanup failed");
            });
            io.submit(() -> {}).get(3, TimeUnit.SECONDS);
            assertThat(metadata.workersExited().toCompletableFuture()).isCompletedExceptionally();
            assertThat(metadata.cleanupCompleted().toCompletableFuture()).isNotDone();
            assertThat(probe.stops).hasValue(workerExitsFirst ? 2 : 1);

            if (!workerExitsFirst) {
                assertThatThrownBy(metadata::close).isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ValidationError.READ_FAILED));
                assertThat(probe.stops).hasValue(2);
                assertThat(metadata.cleanupCompleted().toCompletableFuture()).isNotDone();
            }
            metadata.close();
            metadata.rowsReleased().toCompletableFuture().get(3, TimeUnit.SECONDS);
            metadata.cleanupCompleted().toCompletableFuture().get(3, TimeUnit.SECONDS);
            assertThat(probe.stops).hasValue(3);
            assertThat(probe.inits).hasValue(1);
            assertThat(probe.queries).hasValue(0);
        }
    }

    private static ExecutorService metadataQueryExecutor(boolean workerExitsFirst) {
        if (!workerExitsFirst) return Executors.newSingleThreadExecutor();
        return new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>()) {
            @Override public void execute(Runnable command) {
                var completed = new FutureTask<Void>(command, null);
                super.execute(completed);
                // The caller cannot observe the failure until the worker's exit callbacks have run.
                try {
                    completed.get(3, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(interrupted);
                } catch (ExecutionException | TimeoutException failure) {
                    throw new AssertionError(failure);
                }
            }
        };
    }

    private static Object metadataActivityLock(PdkValidationReads.MetadataRead metadata) throws ReflectiveOperationException {
        // Holding the retirement lock delays only the exit callback: the worker still publishes
        // the native stop failure and the caller still runs the real deferred-read error handler.
        var wrapper = fieldOfType(metadata, ValidationReadHandle.class);
        var managedReader = fieldOfType(wrapper, ValidationReadHandle.class);
        var session = fieldOfType(managedReader, PdkValidationSession.class);
        var lock = PdkValidationSession.class.getDeclaredField("activityLock");
        lock.setAccessible(true);
        return lock.get(session);
    }

    private static <T> T fieldOfType(Object owner, Class<T> type) throws ReflectiveOperationException {
        var field = Arrays.stream(owner.getClass().getDeclaredFields())
                .filter(candidate -> candidate.getType() == type)
                .findFirst().orElseThrow();
        field.setAccessible(true);
        return type.cast(field.get(owner));
    }

    @Test void repeatedCleanupFailureCannotBecomeANativeReleaseReceipt() throws Exception {
        var probe = new Probe("retry-twice", "stop-retry-twice");
        try (var io = Executors.newSingleThreadExecutor()) {
            var cursor = (ValidationReadHandle) scan(probe, io);
            assertThatThrownBy(() -> {
                while (true) {
                    var next = cursor.next();
                    if (next.isEmpty()) break;
                    next.orElseThrow().close();
                }
            }).isInstanceOf(TapstateException.class);
            io.submit(() -> {}).get(3, TimeUnit.SECONDS);
            assertThatThrownBy(cursor::close).isInstanceOf(TapstateException.class);
            assertThat(cursor.workersExited().toCompletableFuture()).isCompletedExceptionally();
            assertThat(cursor.rowsReleased().toCompletableFuture()).isCompleted();
            assertThat(PdkValidationReads.cleanupCompleted(cursor).toCompletableFuture()).isNotDone();
            assertThat(probe.inits).hasValue(1);
            assertThat(probe.stops).hasValue(2);
            cursor.close();
            assertThat(PdkValidationReads.cleanupCompleted(cursor).toCompletableFuture()).isCompleted();
            assertThat(probe.stops).hasValue(3);
            assertThat(probe.inits).hasValue(1);
        }
    }

    @Test void cleanupFailureAndQuietAbandonmentAreNotNormalEof() {
        try (var io = Executors.newSingleThreadExecutor()) {
            for (String mode : List.of("stop-failure", "abandon")) {
                var probe = new Probe(mode, mode);
                try (var cursor = scan(probe, io)) {
                    assertThatThrownBy(() -> {
                        while (true) {
                            var row = cursor.next();
                            if (row.isEmpty()) break;
                            row.orElseThrow().close();
                        }
                    })
                            .isInstanceOf(TapstateException.class);
                }
            }
        }
    }

    @Test void anInterruptedQueryStillRunsConnectorCleanupWithoutAnInheritedInterrupt() throws Exception {
        var probe = new Probe("interrupt-cleanup", "abandon");
        try (var io = Executors.newSingleThreadExecutor(); var cursor = scan(probe, io)) {
            assertThatThrownBy(() -> {
                while (true) {
                    var next = cursor.next();
                    if (next.isEmpty()) break;
                    next.orElseThrow().close();
                }
            }).isInstanceOf(TapstateException.class);
            io.submit(() -> {}).get(3, TimeUnit.SECONDS);
            assertThat(probe.stops.get()).isGreaterThanOrEqualTo(1);
            assertThat(probe.interruptedStops).hasValue(0);
        }
    }

    private static PdkValidationCursor.Decoder decoder(TapTable model, PdkValidationCodecs codecs) {
        return row -> {
            assertThat(Thread.currentThread().getName()).isEqualTo("validation-decode-fixture");
            return ValidationValues.ownRow(Map.of("id", ((TapValue<?, ?>)codecs.select("id", row.get("id"),
                    model.getNameFieldMap().get("id").getTapType()).value()).getValue()), LIMITS);
        };
    }

    private ValidationRowCursor scan(Probe probe, ExecutorService io) {
        return scan(probe, io, PdkValidationSessionTest::decoder, () -> { });
    }

    private ValidationRowCursor scan(Probe probe, ExecutorService io,
            PdkValidationSession.ReadAdmission admission, Runnable guard) {
        return PdkValidationSession.scan("fixture", artifact, probe.settings(), "fixture-content-hash",
                new PdkValidationSession.Scan("records", List.of("id"), 2), admission, guard, io, decodeIo, 1, LIMITS);
    }

    private static Object value(ValidationRowCursor cursor) {
        try (var row = cursor.next().orElseThrow()) { return row.values().fields().get("id"); }
    }

    private static void assertCode(ValidationRowCursor cursor, ValidationError code) {
        assertThatThrownBy(cursor::next).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(code));
    }

    private static final class Probe {
        private final String tag;
        private final String mode;
        private final AtomicInteger inits = new AtomicInteger();
        private final AtomicInteger queries = new AtomicInteger();
        private final AtomicInteger discoveries = new AtomicInteger();
        private final AtomicInteger stops = new AtomicInteger();
        private final AtomicInteger interruptedStops = new AtomicInteger();
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private final CountDownLatch cleanupEntered = new CountDownLatch(1);
        private final AtomicInteger resultSetsClosed = new AtomicInteger();
        private final AtomicReference<Consumer<List<TapTable>>> discovery = new AtomicReference<>();
        private Probe(String tag, String mode) { this.tag = tag; this.mode = mode; }
        private Map<String, Object> settings() {
            var settings=new java.util.LinkedHashMap<String,Object>(Map.of("tag", tag, "mode", mode, "inits", inits, "queries", queries,
                    "discoveries", discoveries, "stops", stops, "entered", entered,
                    "release", release, "discovery", discovery, "interruptedStops", interruptedStops));
            settings.put("cleanupEntered",cleanupEntered);settings.put("resultSetsClosed",resultSetsClosed);return settings;
        }
    }
}
