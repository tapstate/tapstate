package io.tapstate.e2e.cdcfixture;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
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

import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/** Exact capability evidence on the normal registration, discovery and startup paths. */
@TapConnectorClass("cdc-capability-spec.json")
public final class CdcCapabilityConnector implements TapConnector {
    private volatile boolean running;
    private boolean heldReader;
    @Override
    public void registerCapabilities(ConnectorFunctions functions, TapCodecsRegistry codecs) {
        functions.supportCdcEventCapabilities((context, request) -> {
            String configured = String.valueOf(context.getConnectionConfig().get("before"));
            String mode = System.getProperty(key(context) + ".override", configured);
            if ("TIMEOUT".equals(mode)) {
                java.util.concurrent.TimeUnit.SECONDS.sleep(8);
                return new CdcEventCapabilitiesResult(1, Map.of(), Map.of());
            }
            var before = CdcBeforeImage.valueOf(mode);
            System.setProperty(key(context) + ".probe", before.name());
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
            if (!Boolean.getBoolean(key(context) + ".allowReader")) {
                throw new AssertionError("a refused admission opened CDC");
            }
            heldReader = true;
            running = true;
            consumer.streamReadStarted();
            if (Boolean.getBoolean(key(context) + ".seedOne")) {
                consumer.accept(List.of(TapInsertRecordEvent.create().table("orders")
                        .referenceTime(System.currentTimeMillis())
                        .after(Map.of("id", "seed-order", "items", List.of("one")))), "fixture-offset-1");
            }
            while (running && !Thread.currentThread().isInterrupted()) {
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
        functions.supportGetTableNamesFunction((context, size, consumer) -> consumer.accept(List.of("orders")));
    }

    @Override public void init(TapConnectionContext context) {}
    @Override public void stop(TapConnectionContext context) {
        if (heldReader) System.setProperty(key(context) + ".teardown", "stopped");
        running = false;
    }

    @Override
    public void discoverSchema(TapConnectionContext context, List<String> tables, int size,
            Consumer<List<TapTable>> consumer) {
        boolean sink = Boolean.TRUE.equals(context.getConnectionConfig().get("sink"));
        var table = new TapTable("orders");
        table.add(new TapField("id", "string").primaryKeyPos(1));
        table.add(new TapField("items", sink ? "string" : "array"));
        if (sink) table.add(new TapField("ordinal", "integer").primaryKeyPos(2));
        consumer.accept(tables.isEmpty() || tables.contains("orders") ? List.of(table) : List.of());
    }

    @Override
    public ConnectionOptions connectionTest(TapConnectionContext context, Consumer<TestItem> consumer) {
        consumer.accept(new TestItem("fixture", TestItem.RESULT_SUCCESSFULLY));
        return ConnectionOptions.create();
    }

    @Override public int tableCount(TapConnectionContext context) { return 1; }

    private static String key(TapConnectionContext context) {
        return String.valueOf(context.getConnectionConfig().get("recordingKey"));
    }
}
