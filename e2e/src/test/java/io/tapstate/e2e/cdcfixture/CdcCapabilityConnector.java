package io.tapstate.e2e.cdcfixture;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.pdk.apis.TapConnector;
import io.tapdata.pdk.apis.annotations.TapConnectorClass;
import io.tapdata.pdk.apis.context.TapConnectionContext;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.apis.entity.TestItem;
import io.tapdata.pdk.apis.entity.cdc.CdcBeforeImage;
import io.tapdata.pdk.apis.entity.cdc.CdcEventCapabilitiesResult;
import io.tapdata.pdk.apis.entity.cdc.CdcEventCapability;
import io.tapdata.pdk.apis.entity.cdc.CdcEventEmission;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/** Exact capability evidence on the normal registration, discovery and startup paths. */
@TapConnectorClass("cdc-capability-spec.json")
public final class CdcCapabilityConnector implements TapConnector {
    private final CountDownLatch stopped = new CountDownLatch(1);
    private volatile boolean running;
    private boolean heldReader;
    @Override
    public void registerCapabilities(ConnectorFunctions functions, TapCodecsRegistry codecs) {
        functions.supportCdcEventCapabilities((context, request) -> {
            String configured = String.valueOf(context.getConnectionConfig().get("before"));
            String mode = System.getProperty(key(context) + ".override", configured);
            var capabilityFile = file(context, "capabilityFile");
            if (capabilityFile != null && Files.exists(capabilityFile)) mode = Files.readString(capabilityFile).strip();
            if ("TIMEOUT".equals(mode)) {
                // Keep the probe pending until the host cancels it or closes this connector.
                if (!stopped.await(30, TimeUnit.SECONDS)) throw new AssertionError("timeout probe was not closed");
                return new CdcEventCapabilitiesResult(1, Map.of(), Map.of());
            }
            var before = CdcBeforeImage.valueOf(mode);
            System.setProperty(key(context) + ".probe", before.name());
            if (context.getConnectionConfig().get("table") instanceof String) {
                for (String table : request.getTableIds()) System.setProperty(key(context) + ".probe." + table, before.name());
            }
            return new CdcEventCapabilitiesResult(1, Map.of(
                    "UPDATE", new CdcEventCapability(CdcEventEmission.SUPPORTED, before),
                    "DELETE", new CdcEventCapability(CdcEventEmission.SUPPORTED, CdcBeforeImage.FULL)), Map.of());
        });
        functions.supportBatchRead((context, table, offset, size, consumer) -> {
            System.setProperty(key(context) + ".reader", "opened");
            throw new AssertionError("a refused admission opened a snapshot");
        });
        functions.supportStreamRead((context, tables, offset, size, consumer) -> {
            System.setProperty(key(context) + ".reader", "opened");
            var readerFile = file(context, "readerFile");
            if (readerFile == null && !Boolean.getBoolean(key(context) + ".allowReader")) {
                throw new AssertionError("a refused admission opened CDC");
            }
            heldReader = true;
            running = true;
            consumer.streamReadStarted();
            if (readerFile != null) Files.writeString(readerFile, "opened\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            if (Boolean.getBoolean(key(context) + ".seedOne")) {
                var events = tableNames(context).stream().filter(tables::contains)
                        .<TapEvent>map(name -> TapInsertRecordEvent.create().table(name)
                                .referenceTime(System.currentTimeMillis())
                                .after(Map.of("id", "seed-order", "items", List.of("one")))).toList();
                consumer.accept(events, "fixture-offset-1");
            }
            boolean sentUpdate = false;
            while (running && !Thread.currentThread().isInterrupted()) {
                boolean missingOldKey = Boolean.getBoolean(key(context) + ".missingOldKey");
                if (!sentUpdate && (missingOldKey || Boolean.getBoolean(key(context) + ".identityOnly"))) {
                    sentUpdate = true;
                    consumer.accept(List.of(TapUpdateRecordEvent.create().table("orders")
                            .referenceTime(System.currentTimeMillis())
                            .before(missingOldKey ? Map.of() : Map.of("id", "seed-order"))
                            .after(Map.of("id", "seed-order", "items", List.of("replacement")))), "fixture-offset-2");
                }
                java.util.concurrent.locks.LockSupport.parkNanos(10_000_000L);
            }
        });
        functions.supportTimestampToStreamOffset((context, timestamp) -> "fixture-offset");
        functions.supportWriteRecord((context, events, table, consumer) -> {
            System.setProperty(key(context) + ".writes", "performed");
            throw new AssertionError("a refused admission wrote target rows");
        });
        functions.supportCountByPartitionFilterFunction((context, table, filter) -> 0L);
        functions.supportQueryIndexes((context, table, consumer) -> consumer.accept(List.of()));
        functions.supportGetTableNamesFunction((context, size, consumer) -> consumer.accept(tableNames(context)));
    }

    @Override public void init(TapConnectionContext context) {
        var gate = file(context, "sinkGate");
        if (gate == null || !Files.exists(gate)) return;
        try {
            Files.writeString(file(context, "sinkGateReached"), "held");
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
        while (Files.exists(gate) && !Thread.currentThread().isInterrupted()) {
            java.util.concurrent.locks.LockSupport.parkNanos(10_000_000L);
        }
    }
    @Override public void stop(TapConnectionContext context) {
        if (heldReader) System.setProperty(key(context) + ".teardown", "stopped");
        running = false;
        stopped.countDown();
    }

    @Override
    public void discoverSchema(TapConnectionContext context, List<String> tables, int size,
            Consumer<List<TapTable>> consumer) {
        boolean sink = Boolean.TRUE.equals(context.getConnectionConfig().get("sink"));
        var selected = tableNames(context).stream().filter(name -> tables.isEmpty() || tables.contains(name))
                .map(name -> schema(name, sink)).toList();
        consumer.accept(selected);
    }

    private static TapTable schema(String name, boolean sink) {
        var table = new TapTable(name);
        if ("children".equals(name)) {
            table.add(new TapField("child_id", "string").primaryKeyPos(1));
            table.add(new TapField("parent_id", "string"));
            table.add(new TapField("value", "string"));
        } else {
            table.add(new TapField("id", "string").primaryKeyPos(1));
            if ("parents".equals(name)) table.add(new TapField("name", "string"));
            else {
                table.add(new TapField("items", sink ? "string" : "array"));
                if (sink) table.add(new TapField("ordinal", "integer").primaryKeyPos(2));
            }
        }
        return table;
    }

    @Override
    public ConnectionOptions connectionTest(TapConnectionContext context, Consumer<TestItem> consumer) {
        consumer.accept(new TestItem("fixture", TestItem.RESULT_SUCCESSFULLY));
        return ConnectionOptions.create();
    }

    @Override public int tableCount(TapConnectionContext context) { return tableNames(context).size(); }

    private static List<String> tableNames(TapConnectionContext context) {
        Object configured = context.getConnectionConfig().get("table");
        String table = configured instanceof String name ? name : "orders";
        Object extra = context.getConnectionConfig().get("extraTable");
        return extra instanceof String other ? List.of(table, other) : List.of(table);
    }

    private static Path file(TapConnectionContext context, String name) {
        return context.getConnectionConfig().get(name) instanceof String path && !path.isBlank() ? Path.of(path) : null;
    }

    private static String key(TapConnectionContext context) {
        return String.valueOf(context.getConnectionConfig().get("recordingKey"));
    }
}
