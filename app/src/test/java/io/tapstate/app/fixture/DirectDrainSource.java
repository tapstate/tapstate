package io.tapstate.app.fixture;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.pdk.apis.TapConnector;
import io.tapdata.pdk.apis.context.TapConnectionContext;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.apis.entity.TestItem;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.function.Consumer;

/** Records the connector-side outcome of each synchronous delivery in the test's own directory. */
public final class DirectDrainSource implements TapConnector {
    @Override public void registerCapabilities(ConnectorFunctions functions, TapCodecsRegistry codecs) {
        functions.supportTimestampToStreamOffset((context, time) -> {
            if (context.getConnectionConfig().getObject("resolving") instanceof Runnable resolving) resolving.run();
            return 10L;
        });
        functions.supportStreamRead((context, tables, offset, size, consumer) -> {
            var directory = Path.of(context.getConnectionConfig().getString("directory"));
            consumer.streamReadStarted();
            consumer.accept(List.of(row(1)), 11L);
            Files.createFile(directory.resolve("first-returned"));
            try {
                consumer.accept(List.of(row(2)), 12L);
                Files.createFile(directory.resolve("late-returned"));
            } catch (CancellationException cancelled) {
                Files.createFile(directory.resolve("late-cancelled"));
                throw cancelled;
            }
        });
        functions.supportFlushOffsetFunction((context, offset) -> {
            var directory = Path.of(context.getConnectionConfig().getString("directory"));
            try {
                Files.writeString(directory.resolve("flush"), String.valueOf(offset));
            } catch (java.io.IOException failure) {
                throw new java.io.UncheckedIOException(failure);
            }
        });
    }

    private static TapInsertRecordEvent row(int id) {
        return TapInsertRecordEvent.create().table("orders").referenceTime(1L).after(Map.of("id", id));
    }

    @Override public void discoverSchema(TapConnectionContext context, List<String> tables, int size,
            Consumer<List<TapTable>> consumer) {
        var table = new TapTable("orders");
        table.add(new TapField("id", "int"));
        consumer.accept(List.of(table));
    }

    @Override public void init(TapConnectionContext context) {}
    @Override public void stop(TapConnectionContext context) {
        if (context.getConnectionConfig().getObject("stopping") instanceof Runnable stopping) stopping.run();
    }
    @Override public int tableCount(TapConnectionContext context) { return 1; }
    @Override public ConnectionOptions connectionTest(TapConnectionContext context, Consumer<TestItem> consumer) {
        return ConnectionOptions.create();
    }
}
