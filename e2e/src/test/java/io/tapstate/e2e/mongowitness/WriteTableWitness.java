package io.tapstate.e2e.mongowitness;

import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.pdk.apis.functions.connector.target.WriteRecordFunction;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.TreeSet;

/** Observes the call boundary without replacing the connector or changing any argument. */
public final class WriteTableWitness {
    private WriteTableWitness() {}

    /** Record every offered key, including retries that write the same value. */
    static WriteRecordFunction roots(Path file, WriteRecordFunction delegate) {
        String writer = ProcessHandle.current().pid() + "/" + java.util.UUID.randomUUID();
        var sequence = new java.util.concurrent.atomic.AtomicLong();
        return (context, events, table, consumer) -> {
            if (!java.util.Set.of("roots", "cases", "customers", "cpi_case").contains(table.getId())) {
                delegate.writeRecord(context, events, table, consumer);
                return;
            }
            var batch = new StringBuilder();
            long ordinal = sequence.incrementAndGet();
            Path hold = file.resolveSibling("hold");
            boolean blocked = false;
            boolean unconfirmed = false;
            String selected = Files.exists(hold) ? Files.readString(hold) : "";
            for (var event : events) {
                var row = switch (event) {
                    case TapInsertRecordEvent insert -> insert.getAfter();
                    case TapUpdateRecordEvent update -> update.getAfter();
                    case TapDeleteRecordEvent delete -> delete.getBefore();
                    default -> throw new AssertionError(event.getClass());
                };
                Object key = row.containsKey("hospital_code")
                        ? row.get("hospital_code") + "/" + row.get("case_no")
                        : row.getOrDefault("customer_id", row.get("id"));
                if (key == null) throw new AssertionError("Missing root key on " + table.getId());
                if (selected.equals(key.toString())) blocked = true;
                if (selected.equals("after:" + key)) unconfirmed = true;
                batch.append(table.getId()).append(":").append(key).append('\t')
                        .append(writer).append('\t').append(ordinal).append('\n');
            }
            synchronized (WriteTableWitness.class) {
                Files.writeString(file, batch, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            }
            if (blocked) {
                Files.writeString(file.resolveSibling("blocked"), Long.toString(ProcessHandle.current().pid()));
                ObservedMongoConnector.awaitTailRelease(hold);
            }
            delegate.writeRecord(context, events, table, consumer);
            if (unconfirmed) {
                Files.writeString(file.resolveSibling("unconfirmed"), writer);
                ObservedMongoConnector.awaitTailRelease(hold);
            }
        };
    }

    /** Identify the physical destination without recording URI credentials. */
    public static String connectionIdentity(String uri, String database) throws java.security.NoSuchAlgorithmException {
        var connection = new com.mongodb.ConnectionString(uri);
        String selected = database == null || database.isBlank() ? connection.getDatabase() : database;
        String identity = connection.getHosts().stream().sorted().toList() + "\n" + selected;
        return java.util.HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256")
                .digest(identity.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
    }

    /** The first-filing witness observes both the destination and CACHE replica callbacks. */
    public static WriteRecordFunction recordScoped(Path file, WriteRecordFunction delegate) {
        return (context, events, table, consumer) -> {
            var config = context.getConnectionConfig();
            String identity = connectionIdentity(config.getString("uri"), config.getString("database"));
            String fields = table.getNameFieldMap() == null ? "" : String.join(",", new TreeSet<>(table.getNameFieldMap().keySet()));
            synchronized (WriteTableWitness.class) {
                Files.writeString(file, table.getId() + "\t" + events.size() + "\t" + fields + "\t" + identity + "\n",
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            }
            delegate.writeRecord(context, events, table, consumer);
        };
    }

    public static WriteRecordFunction record(Path file, WriteRecordFunction delegate) {
        return (context, events, table, consumer) -> {
            String fields = table.getNameFieldMap() == null ? "" : String.join(",", new TreeSet<>(table.getNameFieldMap().keySet()));
            // One append per invocation, before the real callback can mutate its inputs. The harness
            // stops the pipeline before reading this ledger, including all attempts, not just the last.
            synchronized (WriteTableWitness.class) {
                Files.writeString(file, table.getId() + "\t" + events.size() + "\t" + fields + "\n",
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            }
            delegate.writeRecord(context, events, table, consumer);
        };
    }
}
