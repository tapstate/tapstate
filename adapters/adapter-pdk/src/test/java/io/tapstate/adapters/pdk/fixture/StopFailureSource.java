package io.tapstate.adapters.pdk.fixture;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.pdk.apis.TapConnector;
import io.tapdata.pdk.apis.context.TapConnectionContext;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.apis.entity.TestItem;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;

import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** Each open acquires a distinct release action from this test's configuration. */
public final class StopFailureSource implements TapConnector {
    private Runnable release;

    @Override
    public void registerCapabilities(ConnectorFunctions functions, TapCodecsRegistry codecs) {
        functions.supportStreamRead((context, tables, offset, size, consumer) -> {
            consumer.streamReadStarted();
            if (Boolean.TRUE.equals(context.getConnectionConfig().getObject("failRead"))) {
                throw new IllegalArgumentException("original read");
            }
            consumer.accept(List.of(TapInsertRecordEvent.create().table("t1")
                    .referenceTime(1L).after(Map.of("id", 1))), 1L);
            consumer.streamReadEnded();
        });
    }

    @Override
    public void init(TapConnectionContext context) {
        if (context.getConnectionConfig().getObject("material") instanceof java.util.concurrent.BlockingQueue<?> paths) {
            @SuppressWarnings("unchecked")
            var output = (java.util.concurrent.BlockingQueue<String>) paths;
            output.add((String) context.getConnectionConfig().getObject("sslCA"));
        }
        release = (Runnable) ((Supplier<?>) context.getConnectionConfig().getObject("acquire")).get();
    }

    @Override
    public void stop(TapConnectionContext context) {
        release.run();
    }

    @Override
    public void discoverSchema(TapConnectionContext context, List<String> tables, int size,
            Consumer<List<TapTable>> consumer) {
        var table = new TapTable("t1");
        table.add(new TapField("id", "int"));
        consumer.accept(List.of(table));
    }

    @Override
    public ConnectionOptions connectionTest(TapConnectionContext context, Consumer<TestItem> consumer) {
        return new ConnectionOptions();
    }

    @Override
    public int tableCount(TapConnectionContext context) {
        return 1;
    }
}
