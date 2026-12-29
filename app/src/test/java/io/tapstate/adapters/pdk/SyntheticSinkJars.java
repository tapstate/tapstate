package io.tapstate.adapters.pdk;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

/**
 * Hands the assembly module's tests a synthetic sink connector, which is otherwise reachable only from
 * inside the bridge's own package.
 *
 * <p>It declares the bridge's package for the same reason the real-connector witness next door does: the
 * fixture it needs is package-private, and on the flat test classpath a same-package class can reach it.
 * Nothing here widens the bridge's own surface - the fixture stays package-private, and this is the one
 * place the assembly module's tests touch it, so what they depend on is this method and not the shape of
 * the fixture behind it.
 */
public final class SyntheticSinkJars {

    private SyntheticSinkJars() {
    }

    public static io.tapdata.entity.schema.TapTable writeTable(io.tapstate.spi.sink.TargetTable table) {
        return TargetTapTable.buildForWrite(table);
    }

    /**
     * A sink connector that keeps one mark in the map the plugin contract gives it, and reports on every
     * write whether the mark was already there: 0 the first time, 1 once something has filed it. That
     * number is the whole observation - it is the connector itself saying what it found, rather than the
     * host reading its own object back.
     */
    public static Path stateRecordingSink(Path workDir) {
        return Synthetic.stateRecordingSink(workDir);
    }

    /**
     * A sink connector that writes one line to {@code trace} for each thing done to its target - {@code
     * create:<table>}, {@code clear:<table>}, {@code count:<table>}, {@code stop} - and whose tables already
     * exist where {@code exists} says so.
     */
    public static Path preparationSink(Path workDir, Path trace, boolean exists) {
        return Synthetic.preparationSink(workDir, trace, exists);
    }

    /**
     * A sink connector that writes one line to {@code trace} as it starts ({@code init}), as each write call
     * reaches it ({@code write}) and as it stops ({@code stop}).
     */
    public static Path lifecycleSink(Path workDir, Path trace) {
        return Synthetic.lifecycleSink(workDir, trace);
    }

    /** A registered storage-test artifact: connectionTest is observable, while init and discovery refuse. */
    public static Path registeredStorageProbe(Path workDir, Path trace) {
        return registeredStorageProbe(workDir, trace, "mongodb", "mongodb://fixture/accepted");
    }

    /** A synthetic registered adapter used to observe persisted URI and trust handoff, not certify a release artifact. */
    public static Path registeredStorageProbe(Path workDir, Path trace, String connectorId, String acceptedPrefix) {
        String file = trace.toAbsolutePath().toString().replace("\\", "\\\\").replace("\"", "\\\"");
        String code = """
                package synthetic;
                import io.tapdata.pdk.apis.TapConnector;
                import io.tapdata.pdk.apis.annotations.TapConnectorClass;
                import io.tapdata.pdk.apis.functions.ConnectorFunctions;
                import io.tapdata.entity.codec.TapCodecsRegistry;
                import io.tapdata.pdk.apis.context.TapConnectionContext;
                import io.tapdata.pdk.apis.entity.ConnectionOptions;
                import io.tapdata.pdk.apis.entity.TestItem;
                import io.tapdata.entity.schema.TapTable;
                import java.util.List;
                import java.util.function.Consumer;
                @TapConnectorClass("mongodb-spec.json")
                public class StorageProbe implements TapConnector {
                    public void registerCapabilities(ConnectorFunctions functions, TapCodecsRegistry codecs) {
                        functions.supportWriteRecord((c, e, t, r) -> { throw new AssertionError("business write must not run"); });
                    }
                    public void init(TapConnectionContext context) { throw new AssertionError("init must not run"); }
                    public void stop(TapConnectionContext context) {}
                    public void discoverSchema(TapConnectionContext c, List<String> t, int n, Consumer<List<TapTable>> sink) {
                        throw new AssertionError("discovery must not run");
                    }
                    public int tableCount(TapConnectionContext context) { throw new AssertionError("table count must not run"); }
                    public ConnectionOptions connectionTest(TapConnectionContext context, Consumer<TestItem> sink) throws Throwable {
                        String uri = context.getConnectionConfig().getString("uri");
                        java.nio.file.Files.writeString(java.nio.file.Path.of("%s"), uri + "\\n",
                                java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.APPEND);
                        String ca = context.getConnectionConfig().getString("sslCA");
                        if (ca != null) {
                            try (var input = java.nio.file.Files.newInputStream(java.nio.file.Path.of(ca))) {
                                java.security.cert.CertificateFactory.getInstance("X.509").generateCertificates(input);
                            }
                        }
                        sink.accept(new TestItem("fixture", uri.startsWith("%s")
                                ? TestItem.RESULT_SUCCESSFULLY : TestItem.RESULT_FAILED));
                        return ConnectionOptions.create();
                    }
                }
                """.formatted(file, acceptedPrefix);
        return SyntheticJar.compileToJar(workDir, "synthetic.StorageProbe", code,
                java.util.Map.of("mongodb-spec.json", "{\"properties\":{\"id\":\"" + connectorId + "\"}}"), java.util.Map.of());
    }

    public enum JoinFault { NONE, MISSING_RECEIPT, EVICT_KEY_MODEL }

    /** Read and write actual target images through the transactional Join callback. */
    public static PdkJoinWriter joinWriter(Path directory, List<String> keys, List<Map<String, Object>> rows,
            List<String> calls, boolean lookupFails, boolean nativeKey, boolean ordered, boolean widenFloat,
            boolean widenDocuments, List<String> fields,
            List<Map<String, Object>> withdrawals, JoinFault fault) {
        var spec = """
                {"properties":{"id":"demo","name":"demo"},"configOptions":{"connection":{"properties":{
                "credential":{"type":"string","x-component":"Password"}}}}}
                """;
        var ref = new ConnectorRef(List.of(Synthetic.countingSink(directory)), "synthetic.CountingSink", "2.0.8", null, spec);
        var connector = PdkConnector.open("demo", ref, Map.of("credential", "private-password"));
        var tableModel = new io.tapdata.entity.schema.TapTable("physical");
        if (fault == JoinFault.EVICT_KEY_MODEL) {
            var initial = new io.tapdata.entity.schema.TapField("code", "varchar");
            tableModel.add(initial);
            connector.codecs().registerFromTapValueV2(io.tapdata.entity.schema.value.TapNumberValue.class, (number, field) -> {
                if (field != initial) return "exact:" + number.numberValue();
                connector.runtimeModels.invalidate();
                return number.numberValue();
            });
        } else if (nativeKey) connector.codecs().registerFromTapValue(io.tapdata.entity.schema.value.TapNumberValue.class,
                number -> "exact:" + number.numberValue());
        if (nativeKey) connector.codecs().registerFromTapValue(io.tapdata.entity.schema.value.TapMapValue.class,
                document -> document.getValue().keySet().toString());
        connector.functions().supportTransactionBeginFunction(ctx -> calls.add("begin"))
                .supportTransactionCommitFunction(ctx -> calls.add("commit"))
                .supportTransactionRollbackFunction(ctx -> calls.add("rollback"))
                .supportQueryByAdvanceFilter((ctx, filter, table, consumer) -> {
                    calls.add("lookup");
                    if (lookupFails) throw new IllegalStateException("query refused for private-password at private-target-record");
                    var result = new io.tapdata.pdk.apis.entity.FilterResults();
                    var key = filter.getMatch().get("code");
                    var selected = rows.stream().filter(row -> ordered ? sameDocument(row.get("code"), key)
                            : widenFloat && !keys.isEmpty() ? sameNumber(row.get("code"), key)
                            : !nativeKey || row.get("code").equals(key));
                    if (widenDocuments) selected = selected.map(row -> {
                        var widened = new java.util.LinkedHashMap<String, Object>();
                        ((Map<?, ?>) row.get("code")).forEach((name, value) ->
                                widened.put(name.toString(), ((Number) value).longValue()));
                        return Map.of("code", widened);
                    });
                    if (widenFloat) selected = selected.map(row -> row.get("code") instanceof Float number
                            ? Map.of("code", number.doubleValue()) : row);
                    result.setResults(selected.toList());
                    consumer.accept(result);
                }).supportWriteRecord((ctx, events, table, consumer) -> {
                    for (var event : events) {
                        if (event instanceof io.tapdata.entity.event.dml.TapDeleteRecordEvent delete) {
                            withdrawals.add(new java.util.LinkedHashMap<>(delete.getBefore()));
                            if (ordered) rows.removeIf(row -> sameDocument(row.get("code"), delete.getBefore().get("code")));
                            else if (widenFloat && !keys.isEmpty())
                                rows.removeIf(row -> sameNumber(row.get("code"), delete.getBefore().get("code")));
                            else if (nativeKey) rows.removeIf(row -> row.get("code").equals(delete.getBefore().get("code")));
                            else rows.clear();
                        } else if (event instanceof io.tapdata.entity.event.dml.TapInsertRecordEvent insert)
                            rows.add(new java.util.LinkedHashMap<>(insert.getAfter()));
                        else throw new AssertionError("unexpected Join operation");
                    }
                    if (fault != JoinFault.MISSING_RECEIPT) consumer.accept(new io.tapdata.pdk.apis.entity.WriteListResult<>(1L, 0L, 0L));
                });
        return new PdkJoinWriter(connector, tableModel,
                fields, keys, connector::close);
    }

    private static boolean sameNumber(Object left, Object right) {
        return Double.compare(((Number) left).doubleValue(), ((Number) right).doubleValue()) == 0;
    }

    private static boolean sameDocument(Object left, Object right) {
        return new java.util.ArrayList<>(((Map<?, ?>) left).entrySet())
                .equals(new java.util.ArrayList<>(((Map<?, ?>) right).entrySet()));
    }
}
