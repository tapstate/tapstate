package io.tapstate.e2e.connector;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.logger.TapLogger;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.cache.KVMap;
import io.tapdata.pdk.apis.TapConnector;
import io.tapdata.pdk.apis.annotations.TapConnectorClass;
import io.tapdata.pdk.apis.consumer.StreamReadConsumer;
import io.tapdata.pdk.apis.context.TapConnectionContext;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.apis.entity.ExecuteResult;
import io.tapdata.pdk.apis.entity.FilterResults;
import io.tapdata.pdk.apis.entity.TapExecuteCommand;
import io.tapdata.pdk.apis.entity.TestItem;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.connection.TableInfo;

import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import java.util.stream.Stream;

/**
 * A connector over a directory of comma-separated files: one file per table, a header naming the
 * columns, a row per line. It reads (snapshot and tail) and writes, so one specification can use it at
 * both ends of a pipeline and watch rows cross the product.
 *
 * <p>It exists because the connectors a release ships are not available to this build, and a
 * specification that cannot move a row through a connector is a specification testing the absence of
 * one. Everything the product does around the connector - registering the artifact, resolving the
 * class, deriving the target model, running the DAG, keying the upsert - is the real thing; only the
 * store at each end is a directory instead of a database.
 *
 * <p>A table is published by staging its complete contents beside it and atomically replacing the
 * table's file. Writers must never overwrite a visible table in place because readers open it whole.
 *
 * <h2>Two rules this class must not break</h2>
 *
 * <p><b>It may touch nothing but the JDK and {@code io.tapdata.*}.</b> It is loaded from its jar by an
 * isolating loader that delegates only the frozen PDK contract to the host and resolves nothing else,
 * so a reference to any other type - very much including anything under {@code io.tapstate} - resolves
 * against this jar alone and fails to link at load time. That is not a style rule; it is what the
 * loader does.
 *
 * <p><b>It shares no code with the harness driver that reads the same files.</b> The format is the
 * only thing between them. A count taken through this class would agree with it by construction and
 * would keep agreeing while nothing crossed the product at all.
 *
 * <h2>What its tail can and cannot see</h2>
 *
 * <p>By default the tail replays the table from the beginning. The snapshot and tail overlap, and an
 * idempotent upsert on the discovered key absorbs the repeated rows. A scenario that needs snapshot
 * output followed by an idle tail can opt in to starting at the file's current high-water mark.
 *
 * <p>The tail sees rows appear; it does not see rows change or vanish. Detecting those in a flat file
 * would mean diffing every row on every poll, and no specification needs it yet.
 */
@TapConnectorClass("e2e-file-spec.json")
public class CsvConnector implements TapConnector {

    /**
     * The system property every initialization of this class appends a line to: the jar it was loaded
     * from, and the identity of the loader that loaded it.
     *
     * <p>It is the observable form of what a connector binding a JNI library depends on. The JVM ties such
     * a library to the first class loader that loads it, so a host must reach one connector artifact through
     * one loader however many times it opens it; and a class is initialized once per loader, so one line per
     * staged jar says it does, and a line per test, discovery or pipeline says it does not. No connector in
     * this build can carry a native library to witness that directly. A system property crosses the
     * isolating loader because it is the JDK's, which is all this class may touch.
     */
    public static final String INITIALIZATIONS = "tapstate.e2e.connector-class-initializations";

    static {
        String line = CsvConnector.class.getProtectionDomain().getCodeSource().getLocation()
                + " " + System.identityHashCode(CsvConnector.class.getClassLoader());
        synchronized (System.getProperties()) {
            String recorded = System.getProperty(INITIALIZATIONS, "");
            System.setProperty(INITIALIZATIONS, recorded.isEmpty() ? line : recorded + "\n" + line);
        }
    }

    /** The setting naming the directory this connector reads and writes: a plain filesystem path. */
    private static final String URI = "uri";

    /**
     * A test affordance: when set truthy on a target connection, every write is rejected. It exists so a
     * specification can drive a sink that fails and assert the product's observable-error path end to end -
     * a dead data-plane job becoming a FAILED state and an error count. A sink that never fails cannot
     * witness that path, and the connectors a release ships are not here to fail on demand.
     */
    private static final String FAIL_WRITES = "fail_writes";

    /**
     * A test affordance naming a signal directory that holds a target write until {@code release}
     * appears. The connector creates {@code waiting} after the write has reached it, so an end-to-end
     * case can put two real sink vertices at different durable positions without guessing from timing.
     */
    private static final String HOLD_WRITES = "hold_writes";

    /**
     * A test affordance on the read side, the mirror of {@link #FAIL_WRITES}: when set truthy for one source
     * use, the cdc tail starts and then throws. The connector declares it on its node form and reads it only
     * from the node config, so the published failure case also witnesses that node parameters cross the host
     * boundary. It then asserts the product surfaces the failure as a FAILED state and an error count, even
     * though the tail runs on its own thread and the job reading the ring it fills keeps running over a ring
     * gone quiet. A tail that never fails cannot witness that path.
     */
    private static final String FAIL_CDC = "fail_cdc";

    /** A test affordance for a saved-source witness: discovery fails when persistence loses this secret. */
    private static final String REQUIRE_PASSWORD = "require_password";

    /** A test affordance for a saved source whose shared TLS and SSH secrets must be restored on connection test. */
    private static final String REQUIRE_TRANSPORT_CREDENTIALS = "require_transport_credentials";

    /**
     * A test affordance naming a directory this connector notes every batch of rows it hands over into.
     *
     * <p>It exists because how often a source is read is a fact about the source, and every other way of
     * asking is a fact about the product: a count taken from the product's own metrics, its logs or its
     * ring is the reading of the component whose behaviour is in question. This is the far end saying
     * how many times it was asked, and it is the only witness a second reader cannot hide from - a
     * second one reads through a connector of its own and writes its own line.
     *
     * <p>One file per process, named by process id, so that two members reading one directory neither
     * interleave a line nor need a lock across processes to avoid it - and so a reader of the ledger can
     * see whether one process read twice or two processes read once, which are different defects.
     *
     * <p>A batch handed over is the unit, not a poll: an idle poll of a tail delivers nothing and is a
     * read of nothing, and counting polls would make the ledger a measure of how long the case ran.
     */
    private static final String READ_WITNESS = "read_witness";
    private static final String RESUME_OFFSETS = "resume_offsets";
    private static final String POSITIONED_START_HEARTBEAT = "positioned_start_heartbeat";
    /**
     * A test affordance naming a directory through which a case holds a schema discovery part way through
     * reading a resource of this connector's own jar: the discovery reads the resource's first bytes,
     * creates {@code paused} in the directory, waits for {@code resume} to appear there, then reads the rest
     * and fails if it cannot.
     *
     * <p>It exists because a driver reads its own messages this way, from a static initializer, while its
     * connector starts; and a pipeline's second source can be starting just as its first closes. Holding the
     * read open is what puts two connectors on one jar in that state every time, instead of whenever the two
     * happen to line up.
     */
    private static final String PAUSE_RESOURCE_READ = "pause_resource_read";
    /** How long a held read waits to be told to go on before it gives up. */
    private static final long PAUSE_LIMIT_MILLIS = 60_000;

    /**
     * A test affordance naming a directory this connector notes every row it writes into: which process and which
     * writer wrote it, in which of that writer's batches, as what change, into which table, its id and sequence, and
     * the table the row itself carries. The last is what a batch mixing tables shows: a write call names one table and
     * every row of it lands there, so the table written into cannot tell a mixed batch from a clean one.
     *
     * <p>The write-side mirror of {@link #READ_WITNESS}, for the same reason: which writer a row goes to is decided
     * inside the product, and the far end is the one witness the product cannot shape. A writer is a connector -
     * each of a sink's writers opens one of its own - so this connector's identity in its process names the
     * writer. One file per process, appended one batch at a time, so no two processes share a file and a batch is
     * never split. A row is noted once it is in the table, and before anything holds it after the write.
     */
    private static final String WRITE_WITNESS = "write_witness";

    /**
     * A test affordance naming a directory whose files hold a read or a write back. On a source, while
     * {@code read-<table>} is there, the table's load waits before it is read. On a target, while
     * {@code before-<table>-<id>} is there, a batch carrying that row waits before it is written; while
     * {@code after-<table>-<id>} is there, a batch carrying it is written and then waits before it is reported
     * done. Whatever is held leaves {@code held-<read|before|after>-<table>[-<id>]-<pid>} beside it, so a case
     * can tell which process holds it, and lets go once the case removes the file it is waiting on. A held write
     * waits outside the table's lock, so the table's other writers are not held with it.
     */
    private static final String HOLD = "hold";

    /** Lets a static source fixture start its live tail after the snapshot's existing rows. */
    private static final String START_AFTER_EXISTING_ROWS = "start_after_existing_rows";

    /** The column every table a case seeds is named by. */
    private static final String ID_COLUMN = "id";

    /** The column every table a case seeds carries a changing value in. */
    private static final String SEQ_COLUMN = "seq";

    /** What this connector says when it is driven without the password its settings declare it needs. */
    private static final String CANNOT_AUTHENTICATE = "password authentication failed: no password was given";

    /**
     * The same refusal said on the contract's shared static channel, deliberately in different words: a
     * reader of the tail cannot tell which channel carried a sentence, so two sentences that read alike
     * would let either channel alone satisfy a witness meant to hold both.
     */
    private static final String CANNOT_AUTHENTICATE_ALOUD =
            "the connection was refused before any row was read";

    /** What it says on the context log when its change stream dies, written on the tail's own thread. */
    private static final String CDC_STREAM_DIED = "the change stream stopped and will not resume";

    /** The same, on the shared static channel; different words for the reason the pair above gives. */
    private static final String CDC_STREAM_DIED_ALOUD = "no further changes will be read from this source";

    private static final String SUFFIX = ".csv";

    /**
     * What a table's content is staged under while the table is being replaced. The format's suffix is
     * absent from it on purpose: a staging file that outlived a crash is then not a table by the same
     * reading that lists the tables, and no lookup resolves to it.
     */
    private static final String STAGING_SUFFIX = ".staging";

    /** What the file a table's writes meet on ends with; see {@link #lockNameOf}. */
    private static final String LOCK_SUFFIX = ".lock";

    /** How long a write waits for the table while another holds it before saying so. */
    private static final long LOCK_WAIT_NANOS = TimeUnit.SECONDS.toNanos(60);

    /**
     * The one command the read face dispatches. It is pinned on both sides on purpose: the caller sends
     * only this name and this connector answers only this name, so the command channel cannot become a
     * way to reach anything else the connector can do.
     */
    private static final String QUERY_COMMAND = "executeQuery";

    /** Every column is text: a comma-separated file declares no types, so inventing one would be a lie. */
    private static final String COLUMN_TYPE = "string";

    private static final long POLL_MILLIS = 100;

    /**
     * The key this connector files its own name under, in the notepad the engine hands it. Public because
     * the witness that reads the notepad out of the store has to name the same key, and a copy of the
     * string in the test is a copy that can drift.
     */
    public static final String IDENTITY = "csv-source-identity";

    /** Set by {@code stop}; the tail also honours its thread's interrupt. Both signals arrive on cancel. */
    private volatile boolean stopped;
    private final ReentrantReadWriteLock sinkWrites = new ReentrantReadWriteLock();

    /** How many batches this writer has written, which numbers them in the write witness. */
    private final AtomicLong batches = new AtomicLong();

    public CsvConnector() {
    }

    @Override
    public void registerCapabilities(ConnectorFunctions functions, TapCodecsRegistry codecs) {
        functions
                .supportBatchRead((context, table, offset, size, consumer) -> {
                    holdTheReadWhileHeld(context, table.getId());
                    List<TapEvent> rows = snapshot(context, table.getId());
                    noteRead(context, "snapshot", table.getId(), rows.size());
                    consumer.accept(rows, null);
                })
                .supportQueryByAdvanceFilter((context, filter, table, consumer) -> {
                    Map<String, Object> match = filter.getMatch() == null ? Map.of() : filter.getMatch();
                    List<Map<String, Object>> selected = new ArrayList<>();
                    int limit = filter.getLimit() == null ? Integer.MAX_VALUE : filter.getLimit();
                    for (Map<String, Object> row : rows(file(context, table.getId()))) {
                        if (match.entrySet().stream()
                                .allMatch(entry -> Objects.equals(row.get(entry.getKey()), entry.getValue()))) {
                            selected.add(row);
                            if (selected.size() == limit) {
                                break;
                            }
                        }
                    }
                    FilterResults result = new FilterResults();
                    result.setResults(selected);
                    consumer.accept(result);
                })
                .supportStreamRead((context, tables, offset, size, consumer) -> {
                    mintTheIdentityOnce(context);
                    tail(context, tables, offset, consumer);
                })
                // A streaming source states where its stream stands, and this one does the same. A snapshot
                // samples it before reading its first row and hands it on as the seam the tail joins at; a
                // source that names no position leaves that join to guesswork, which a snapshot followed by
                // a tail refuses rather than papers over. Every stream-capable connector the ecosystem ships
                // declares this -- the only ones that do not are its own benchmark fixtures.
                .supportTimestampToStreamOffset((context, startTime) -> {
                    Path holds = configuredDirectory(context, HOLD);
                    if (holds != null) {
                        waitWhileHeld(holds.resolve("offset"), holds.resolve(
                                witnessPrefix(holds) + "held-offset-" + ProcessHandle.current().pid()));
                    }
                    return highWaterMarks(context, tableNames(context));
                })
                .supportWriteRecord((context, events, table, consumer) ->
                        consumer.accept(write(context, events, table)))
                .supportClearTable((context, event) -> clear(context, event.getTableId()))
                .supportCountByPartitionFilterFunction((context, table, filter) ->
                        rows(file(context, table.getId())).size())
                // The three the read face drives. Registering them is what lets a specification exercise
                // the browse chain without a real database at the far end; a connector missing any one of
                // them is refused by name before the read starts.
                .supportGetTableNamesFunction((context, batchSize, consumer) ->
                        consumer.accept(tableNames(context)))
                .supportGetTableInfoFunction(CsvConnector::tableInfo)
                .supportExecuteCommandFunction((context, command, consumer) ->
                        consumer.accept(execute(context, command)));
    }

    /**
     * Writes the name this source knows itself by, once, and never again - the shape a real connector's
     * own memory takes, reduced to the part the engine is responsible for. A PostgreSQL source records the
     * replication slot it created; a change-data reader records the server name its recorded positions are
     * filed under. Both are minted on a first run, looked up on every run after, and unrecoverable when the
     * notepad handed over is empty: the connector concludes it has never run here and mints another.
     *
     * <p>Nothing in this connector ever reads the value back. Being handed back the same bytes is the whole
     * of its job, which is what makes it usable as a witness: a fresh value where the old one should be is
     * exactly the failure a real connector suffers, and it is visible without a real database to suffer it
     * on. It is minted on the stream read rather than the snapshot because that is where a real one mints
     * it - the drive that needs a name to file positions under.
     */
    private static void mintTheIdentityOnce(TapConnectorContext context) {
        KVMap<Object> notes = context.getStateMap();
        if (notes.get(IDENTITY) == null) {
            notes.put(IDENTITY, UUID.randomUUID().toString());
        }
    }

    @Override
    public void init(TapConnectionContext context) {
        if (passwordRequired(context) && !passwordPresent(context)) {
            // A connector knows why it cannot open a connection, and nothing outside it does: to the host
            // this is one more read that failed. It says so on both of the channels the contract gives it
            // -- the log on the context it was driven with, and the shared static one -- because the real
            // connectors use both, and a witness that carried only one would leave the other's users with
            // the silence this exists to remove.
            context.getLog().error(CANNOT_AUTHENTICATE + " for the directory {}", directory(context));
            TapLogger.error("CsvConnector", CANNOT_AUTHENTICATE_ALOUD);
            // The failure it throws says less than the two lines above on purpose. What the host can see
            // from outside is only that a read failed; a thrown message repeating what the connector just
            // logged would let a witness of "the connector's words arrived" pass on the host's own line.
            throw new IllegalStateException("cannot open a connection");
        }
        stopped = false;
    }

    @Override
    public void stop(TapConnectionContext context) {
        stopped = true;
        // A stop releases held callbacks, then waits until none can still mutate the fixture's files.
        var drain = sinkWrites.writeLock();
        drain.lock();
        drain.unlock();
    }

    /**
     * The tables and their columns, read from each file's header. The first column is reported as the
     * primary key: a comma-separated file declares no key, and the product derives the upsert key from
     * this model, so a connector that reported none would leave every sink writing it unkeyed.
     */
    @Override
    public void discoverSchema(
            TapConnectionContext context, List<String> tables, int tableSize, Consumer<List<TapTable>> consumer) {
        if (passwordRequired(context) && !passwordPresent(context)) {
            throw new IllegalArgumentException("this connector requires the 'password' setting");
        }
        readOwnResourceWhenAsked(context);
        List<TapTable> discovered = new ArrayList<>();
        for (String name : tables.isEmpty() ? tableNames(context) : tables) {
            List<String> header = header(file(context, name));
            if (header.isEmpty()) {
                continue;
            }
            TapTable table = new TapTable(name);
            for (int column = 0; column < header.size(); column++) {
                TapField field = new TapField(header.get(column), COLUMN_TYPE);
                if (column == 0) {
                    field.primaryKeyPos(1);
                }
                table.add(field);
            }
            discovered.add(table);
        }
        consumer.accept(discovered);
    }

    @Override
    public ConnectionOptions connectionTest(TapConnectionContext context, Consumer<TestItem> consumer) {
        boolean reachable = Files.isDirectory(directory(context));
        consumer.accept(new TestItem(
                "directory",
                reachable ? TestItem.RESULT_SUCCESSFULLY : TestItem.RESULT_FAILED,
                reachable ? null : directory(context) + " is not a directory"));
        if (transportCredentialsRequired(context)) {
            boolean present = transportCredentialsPresent(context);
            consumer.accept(new TestItem(
                    "transport credentials",
                    present ? TestItem.RESULT_SUCCESSFULLY : TestItem.RESULT_FAILED,
                    present ? null : "configured transport credentials were not restored"));
        }
        return ConnectionOptions.create();
    }

    @Override
    public int tableCount(TapConnectionContext context) {
        return tableNames(context).size();
    }

    // ---- reads -----------------------------------------------------------------------------------

    /** Every row the table holds now, insert-shaped: a batch read yields insert-shaped rows only. */
    private List<TapEvent> snapshot(TapConnectionContext context, String table) {
        List<TapEvent> events = new ArrayList<>();
        for (Map<String, Object> row : rows(file(context, table))) {
            // JSON and CSV cannot seed distinct Integer and String keys with the same text.
            if (context.getConnectionConfig() != null
                    && Boolean.TRUE.equals(context.getConnectionConfig().getObject("mixed_map_keys"))) {
                Map<Object, Object> nested = new LinkedHashMap<>();
                nested.put(7, "number-key");
                nested.put("7", "text-key");
                row.put("dict", nested);
            }
            events.add(insert(context, table, row));
        }
        return events;
    }

    /**
     * Polls each table for rows it has not delivered yet and streams them until the run is cancelled.
     * Cancellation arrives as an interrupt, a {@code stop}, or both; either ends the loop, because a
     * tail that outlived its cancel would hold the connector's loader open behind it.
     */
    private void tail(TapConnectionContext context, List<String> tables, Object offset, StreamReadConsumer consumer) {
        // Count the stream invocation even when it never produces a nonempty batch.
        noteWitness(context, "tail_witness", "open", String.join(",", tables), 0);
        Map<String, Long> delivered = new LinkedHashMap<>();
        var connection = context.getConnectionConfig();
        boolean resumeOffsets = connection != null && Boolean.parseBoolean(String.valueOf(connection.getObject(RESUME_OFFSETS)));
        if (resumeOffsets) {
            if (!(offset instanceof Map<?, ?> positions)) throw new IllegalArgumentException("expected saved table offsets");
            var ends = highWaterMarks(context, tables);
            for (String table : tables) {
                if (!(positions.get(table) instanceof Number saved) || saved.longValue() < 0 || saved.longValue() > ends.get(table))
                    throw new IllegalArgumentException("table offset is unavailable: " + table);
                rejectExpiredOffset(context, table, saved.longValue());
                delivered.put(table, saved.longValue());
                noteRead(context, "offsets", table, saved.longValue());
            }
        } else if (connection != null && Boolean.parseBoolean(String.valueOf(connection.getObject(START_AFTER_EXISTING_ROWS)))) {
            delivered.putAll(highWaterMarks(context, tables));
        }
        consumer.streamReadStarted();
        if (cdcRejected(context)) {
            // The stream started, then dies - the read-side mirror of a rejected write. The product wraps
            // whatever the tail throws and surfaces it as an observable failure; the type here is immaterial.
            // It says why first, on both channels: this runs on the tail's own thread, which is the host's
            // but not the one reconciling, so a line written here is the case for carrying the attribution
            // onto the thread a drive actually runs on rather than onto the caller that started it.
            context.getLog().error(CDC_STREAM_DIED + " for {}", tables);
            TapLogger.error("CsvConnector", CDC_STREAM_DIED_ALOUD);
            throw new IllegalStateException(
                    "the '" + FAIL_CDC + "' setting makes this source's cdc stream fail");
        }
        if (resumeOffsets && Boolean.parseBoolean(String.valueOf(connection.getObject(POSITIONED_START_HEARTBEAT)))
                && !stopped && !Thread.currentThread().isInterrupted()) {
            // The supplied position was accepted for every table. Report it even when there are no changes.
            consumer.accept(List.of(), new LinkedHashMap<>(delivered));
        }
        while (!stopped && !Thread.currentThread().isInterrupted()) {
            for (String table : tables) {
                List<TapEvent> fresh = new ArrayList<>();
                for (Map<String, Object> row : rows(file(context, table))) {
                    long id = idOf(row);
                    if (id > delivered.getOrDefault(table, 0L)) {
                        fresh.add(insert(context, table, row));
                        delivered.put(table, id);
                    }
                }
                if (!fresh.isEmpty()) {
                    noteRead(context, "tail", table, fresh.size());
                    try {
                        consumer.accept(fresh, resumeOffsets ? new LinkedHashMap<>(delivered) : null);
                    } catch (RuntimeException failure) {
                        Path holds = configuredDirectory(context, HOLD);
                        if (holds != null) {
                            waitWhileHeld(holds.resolve("tail-failure"), holds.resolve("held-tail-failure"));
                        }
                        throw failure;
                    }
                }
            }
            if (!pausedBetweenPolls(POLL_MILLIS)) {
                break;
            }
        }
        consumer.streamReadEnded();
    }

    private void rejectExpiredOffset(TapConnectionContext context, String table, long offset) {
        Path holds = configuredDirectory(context, HOLD);
        if (holds == null) return;
        Path retentionFloor = holds.resolve("retained-from-" + table);
        if (!Files.exists(retentionFloor)) return;
        try {
            long earliest = Long.parseLong(Files.readString(retentionFloor).strip());
            if (offset < earliest) {
                noteRead(context, "expired-offset", table, offset);
                throw new IllegalArgumentException("saved offset " + offset + " for " + table
                        + " predates retained offset " + earliest + "; explicitly run a full load to rebuild the target");
            }
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    /**
     * Where each table's tail stands right now: the highest ordering column value the file currently
     * holds, and zero for a table with no rows yet. Serializable on purpose -- a recorded position is
     * written down and read back by a later run, so it outlives the process that sampled it.
     *
     * <p>The default tail replays the table. Fixtures can opt in to starting at this position.
     */
    private static LinkedHashMap<String, Long> highWaterMarks(TapConnectionContext context, List<String> tables) {
        LinkedHashMap<String, Long> marks = new LinkedHashMap<>();
        for (String table : tables) {
            long high = 0;
            for (Map<String, Object> row : rows(file(context, table))) {
                high = Math.max(high, idOf(row));
            }
            marks.put(table, high);
        }
        return marks;
    }

    /**
     * A row's position in the tail's order, taken from its first column. The tail delivers rows whose
     * position it has not reached yet, so the column has to order them; a file whose first column does
     * not is a file this connector cannot tail, and saying so beats delivering an arbitrary subset.
     */
    private static long idOf(Map<String, Object> row) {
        Object first = row.values().iterator().next();
        try {
            return Long.parseLong(String.valueOf(first));
        } catch (NumberFormatException e) {
            throw new IllegalStateException("the first column orders the tail, so it must be a whole number: " + first, e);
        }
    }

    private static TapEvent insert(TapConnectionContext context, String table, Map<String, Object> row) {
        // A CSV seed cannot itself express an arbitrary-precision number from a driver.
        if (context.getConnectionConfig() != null
                && context.getConnectionConfig().getObject("integer_field") instanceof String field) {
            row.computeIfPresent(field, (key, value) -> new java.math.BigInteger(value.toString()));
        } else if (context.getConnectionConfig() != null
                && context.getConnectionConfig().getObject("decimal_field") instanceof String field) {
            row.computeIfPresent(field, (key, value) -> new java.math.BigDecimal(value.toString()));
        } else if (context.getConnectionConfig() != null
                && context.getConnectionConfig().getObject("local_time_field") instanceof String field) {
            row.computeIfPresent(field, (key, value) -> java.time.LocalDateTime.parse(value.toString()));
        } else if (context.getConnectionConfig() != null
                && context.getConnectionConfig().getObject("local_time_array_field") instanceof String field) {
            row.computeIfPresent(field, (key, value) -> {
                var text = value.toString();
                if (!text.startsWith("[") || !text.endsWith("]")) return value;
                var clock = java.time.LocalDateTime.parse(text.substring(1, text.length() - 1));
                return new io.tapdata.entity.schema.value.TapRawValue(new Object[] {new Object[] {clock}});
            });
        } else if (context.getConnectionConfig() != null
                && context.getConnectionConfig().getObject(table + "_double") instanceof String field) {
            row.computeIfPresent(field, (key, value) -> new io.tapdata.entity.schema.value.TapNumberValue(
                    Double.valueOf(value.toString())));
        }
        return TapInsertRecordEvent.create().table(table).referenceTime(System.currentTimeMillis()).after(row);
    }

    // ---- writes ----------------------------------------------------------------------------------

    /** Clears an existing table while retaining its declared columns for the next write. */
    private static void clear(TapConnectorContext context, String table) {
        Path file = file(context, table);
        write(file, header(file), List.of());
    }

    /**
     * Applies a batch to the target file, creating it when this is the first write. Rows are keyed on
     * the target model's primary key when it declares one, and appended when it does not - the product
     * resolves that key from the source's discovered model, so a target written without a discovery
     * behind it is the one that grows a duplicate per replayed row.
     */
    private WriteListResult<TapRecordEvent> write(
            TapConnectionContext context, List<TapRecordEvent> events, TapTable target) {
        var active = sinkWrites.readLock();
        active.lock();
        try {
            if (stopped) {
                throw new IllegalStateException("the file connector has stopped");
            }
            return writeWhileRunning(context, events, target);
        } finally {
            active.unlock();
        }
    }

    private WriteListResult<TapRecordEvent> writeWhileRunning(
            TapConnectionContext context, List<TapRecordEvent> events, TapTable target) {
        awaitWriteRelease(context);
        if (writesRejected(context)) {
            // The product wraps whatever a connector's write throws into a coded write failure, so the type
            // here is immaterial; what matters is that the batch does not complete.
            throw new IllegalStateException(
                    "the '" + FAIL_WRITES + "' setting makes this sink reject every write");
        }
        Path file = file(context, target.getId());
        holdWhileHeld(context, "before", target.getId(), events);
        WriteListResult<TapRecordEvent> written = exclusively(file, () -> apply(file, events, target));
        noteWritten(context, target.getId(), events);
        holdWhileHeld(context, "after", target.getId(), events);
        return written;
    }

    /** Waits while the hold on reading {@code table}'s load is in place, leaving a note that this process holds it. */
    private void holdTheReadWhileHeld(TapConnectionContext context, String table) {
        Path holds = configuredDirectory(context, HOLD);
        if (holds != null) {
            waitWhileHeld(holds.resolve("read-" + table), holds.resolve("held-read-" + table + "-"
                    + ProcessHandle.current().pid()));
        }
    }

    /** Leaves {@code held} to say this process is held, then waits while {@code hold} is in place. */
    private void waitWhileHeld(Path hold, Path held) {
        if (!Files.exists(hold)) {
            return;
        }
        try {
            Files.writeString(held, "");
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
        while (Files.exists(hold) && !stopped && !Thread.currentThread().isInterrupted()) {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(POLL_MILLIS));
        }
    }

    /**
     * Waits while {@code phase}'s hold on any row of {@code events} is in place, leaving a note that this process
     * holds it. Nothing is held on a connection that named no hold directory.
     */
    private void holdWhileHeld(TapConnectionContext context, String phase, String table, List<TapRecordEvent> events) {
        Path holds = configuredDirectory(context, HOLD);
        if (holds == null) {
            return;
        }
        for (TapRecordEvent event : events) {
            String id = String.valueOf(imageOf(event).get(ID_COLUMN));
            waitWhileHeld(holds.resolve(phase + "-" + table + "-" + id),
                    holds.resolve("held-" + phase + "-" + table + "-" + id + "-" + ProcessHandle.current().pid()));
        }
    }

    /**
     * Notes {@code events} in the write witness, one line a row, appended with a single write to this process's
     * own file. Nothing is noted on a connection that named no witness directory.
     */
    private void noteWritten(TapConnectionContext context, String table, List<TapRecordEvent> events) {
        Path witness = configuredDirectory(context, WRITE_WITNESS);
        if (witness == null) {
            return;
        }
        long pid = ProcessHandle.current().pid();
        String writer = Integer.toHexString(System.identityHashCode(this));
        long batch = batches.incrementAndGet();
        StringBuilder lines = new StringBuilder();
        for (TapRecordEvent event : events) {
            Map<String, Object> image = imageOf(event);
            String op = event instanceof TapDeleteRecordEvent ? "d" : event instanceof TapUpdateRecordEvent ? "u" : "i";
            lines.append(pid).append('\t').append(writer).append('\t').append(batch).append('\t').append(op)
                    .append('\t').append(table).append('\t').append(image.get(ID_COLUMN))
                    .append('\t').append(image.get(SEQ_COLUMN))
                    .append('\t').append(event.getTableId() == null ? "" : event.getTableId())
                    .append(System.lineSeparator());
        }
        Path ledger = witness.resolve("writes-" + pid + ".tsv");
        try {
            Files.createDirectories(witness);
            try (FileOutputStream out = new FileOutputStream(ledger.toFile(), true)) {
                out.write(lines.toString().getBytes(StandardCharsets.UTF_8));
            }
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    /** The image a change carries its row in: the earlier one for a removal, which has no other. */
    private static Map<String, Object> imageOf(TapRecordEvent event) {
        Map<String, Object> image = event instanceof TapDeleteRecordEvent delete ? delete.getBefore() : after(event);
        return image == null ? Map.of() : image;
    }

    /** The directory a test affordance names on this connection, or null where it names none. */
    private static Path configuredDirectory(TapConnectionContext context, String setting) {
        Object configured = context.getConnectionConfig() == null
                ? null
                : context.getConnectionConfig().getObject(setting);
        return configured == null || String.valueOf(configured).isBlank() ? null : Path.of(String.valueOf(configured));
    }

    /** Applies {@code events} to the table in {@code file}: read it, change it, put it back whole. */
    private static WriteListResult<TapRecordEvent> apply(Path file, List<TapRecordEvent> events, TapTable target) {
        List<String> key = primaryKeyOf(target);
        Map<String, Map<String, Object>> byKey = new LinkedHashMap<>();
        List<Map<String, Object>> appended = new ArrayList<>();
        for (Map<String, Object> existing : rows(file)) {
            if (key.isEmpty()) {
                appended.add(existing);
            } else {
                byKey.put(keyOf(existing, key), existing);
            }
        }

        long inserted = 0;
        long modified = 0;
        long removed = 0;
        for (TapRecordEvent event : events) {
            Map<String, Object> after = after(event);
            if (event instanceof TapDeleteRecordEvent delete) {
                if (!key.isEmpty() && byKey.remove(keyOf(delete.getBefore(), key)) != null) {
                    removed++;
                }
                continue;
            }
            if (key.isEmpty()) {
                appended.add(after);
                inserted++;
            } else if (byKey.put(keyOf(after, key), after) == null) {
                inserted++;
            } else {
                modified++;
            }
        }

        List<Map<String, Object>> rows = key.isEmpty() ? appended : new ArrayList<>(byKey.values());
        write(file, header(target, rows), rows);
        return new WriteListResult<TapRecordEvent>()
                .insertedCount(inserted)
                .modifiedCount(modified)
                .removedCount(removed);
    }

    /** Holds this target's write at the connector boundary until the harness releases it. */
    private void awaitWriteRelease(TapConnectionContext context) {
        Object configured = context.getConnectionConfig() == null
                ? null
                : context.getConnectionConfig().getObject(HOLD_WRITES);
        if (configured == null || String.valueOf(configured).isBlank()) {
            return;
        }
        Path signals = Path.of(String.valueOf(configured));
        try {
            Files.createDirectories(signals);
            Files.writeString(signals.resolve("waiting"), "");
        } catch (IOException failure) {
            throw new UncheckedIOException("publishing the held-write signal at " + signals, failure);
        }
        while (!Files.exists(signals.resolve("release"))) {
            if (stopped) {
                throw new IllegalStateException("a held target write was stopped before release");
            }
            if (!pausedBetweenPolls(20)) {
                throw new IllegalStateException("a held target write was interrupted before release");
            }
        }
    }

    /**
     * Runs {@code work} as the only write of {@code file}'s table, in this process and in every other on this
     * machine. A write reads the table, applies its batch and puts the whole table back, so two at once would each
     * put back a table missing the other's rows - and a sink's writers write one table at once as a matter of
     * course, each with a connector of its own and spread over every member, as they would a database.
     *
     * <p>A lock on a file beside the table is what processes meet on, under a name that is not a table's.
     * Writers in this JVM also meet on an interned, canonical lock path: the string pool and system properties
     * are shared even when their connectors have different class loaders. Its monitor only guards a shared
     * ownership marker, so waiting for ownership can use the same deadline as waiting for the file lock.
     * Ownership covers opening and closing the channel as well as applying the batch. A released channel's
     * close can otherwise remove a newer channel's lock from the JDK registry, and on POSIX can release this
     * process's locks on the same file.
     */
    private static <T> T exclusively(Path file, java.util.function.Supplier<T> work) {
        long deadline = System.nanoTime() + LOCK_WAIT_NANOS;
        Path lockFile = file.resolveSibling(lockNameOf(file.getFileName().toString()));
        try {
            Files.createDirectories(file.getParent());
            String processLock = ("io.tapstate.e2e.csv-writer:"
                    + lockFile.getParent().toRealPath().resolve(lockFile.getFileName())).intern();
            acquireProcessLock(processLock, file, deadline);
            try {
                try (FileChannel channel = FileChannel.open(
                        lockFile, StandardOpenOption.CREATE, StandardOpenOption.WRITE)) {
                    FileLock held = acquire(channel, file, deadline);
                    try {
                        return work.get();
                    } finally {
                        held.release();
                    }
                }
            } finally {
                synchronized (processLock) {
                    System.clearProperty(processLock);
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException("cannot hold the table at " + file + " for a write", e);
        }
    }

    /** Claims the table in this JVM without holding a monitor while the batch or channel close runs. */
    private static void acquireProcessLock(String processLock, Path file, long deadline) {
        while (true) {
            synchronized (processLock) {
                if (System.getProperty(processLock) == null) {
                    System.setProperty(processLock, "held");
                    return;
                }
            }
            awaitLock(file, deadline);
        }
    }

    /**
     * The name of the file the writes of the table in {@code tableFileName} meet on: fixed by the table's name, short
     * whatever that name's length - a table whose own name fills the filesystem's limit still has one - and neither
     * ending the way a table does nor visible beside the tables. Public so a case can tell the lock from anything
     * left behind beside a table it replaced: the lock stays once released, since deleting it while another writer
     * may have it open would leave two files to meet on.
     */
    public static String lockNameOf(String tableFileName) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(tableFileName.getBytes(StandardCharsets.UTF_8));
            return "." + HexFormat.of().formatHex(digest, 0, 16) + LOCK_SUFFIX;
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("every Java runtime carries SHA-256", e);
        }
    }

    /** The lock on {@code channel}'s file, waiting for whichever writer holds it now, here or elsewhere. */
    private static FileLock acquire(FileChannel channel, Path file, long deadline) throws IOException {
        while (true) {
            try {
                FileLock held = channel.tryLock();
                if (held != null) {
                    return held;
                }
            } catch (OverlappingFileLockException heldInThisProcess) {
                // Another writer in this process holds it; wait for it as for a writer in another process.
            }
            awaitLock(file, deadline);
        }
    }

    private static void awaitLock(Path file, long deadline) {
        if (System.nanoTime() - deadline > 0) {
            throw new IllegalStateException("the table at " + file + " was held by another write for over "
                    + TimeUnit.NANOSECONDS.toSeconds(LOCK_WAIT_NANOS) + "s");
        }
        LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
    }

    /**
     * The target's key columns, or none when it declares no structure at all.
     *
     * <p>The guard is not defensive style: when no source model was discovered, the product hands the sink a
     * table carrying an id and nothing else, meaning "infer the structure and the keying yourself" - and on
     * that table {@code primaryKeys()} throws, because it reads a field map that was never built. Asking the
     * natural question the natural way is what crashes, so the question has to be asked around.
     */
    private static List<String> primaryKeyOf(TapTable target) {
        return target.getNameFieldMap() == null ? List.of() : new ArrayList<>(target.primaryKeys());
    }

    private static Map<String, Object> after(TapRecordEvent event) {
        if (event instanceof TapInsertRecordEvent insert) {
            return insert.getAfter();
        }
        if (event instanceof TapUpdateRecordEvent update) {
            return update.getAfter();
        }
        return Map.of();
    }

    /**
     * The columns the target file carries: the resolved target model's fields when the product supplied
     * one, and otherwise whatever the rows themselves hold. The model is the better answer because it
     * names the columns in the order the source declared them, and a file has to fix an order.
     */
    private static List<String> header(TapTable target, List<Map<String, Object>> rows) {
        if (target.getNameFieldMap() != null && !target.getNameFieldMap().isEmpty()) {
            return new ArrayList<>(target.getNameFieldMap().keySet());
        }
        List<String> columns = new ArrayList<>();
        for (Map<String, Object> row : rows) {
            for (String column : row.keySet()) {
                if (!columns.contains(column)) {
                    columns.add(column);
                }
            }
        }
        return columns;
    }

    private static String keyOf(Map<String, Object> row, List<String> key) {
        StringBuilder value = new StringBuilder();
        for (String column : key) {
            value.append(String.valueOf(row.get(column))).append('\0');
        }
        return value.toString();
    }

    // ---- the read face ---------------------------------------------------------------------------

    /**
     * What one table measures. Counted and measured off the file rather than estimated: a directory is
     * small enough that an exact answer costs nothing, and a specification asserting a total wants the
     * number the collection actually holds.
     */
    private static TableInfo tableInfo(TapConnectionContext context, String table) {
        Path file = file(context, table);
        long rows = rows(file).size();
        long bytes = sizeOf(file);
        return TableInfo.create()
                .numOfRows(rows)
                .storageSize(bytes)
                .avgObjSize(rows == 0 ? 0L : bytes / rows);
    }

    private static long sizeOf(Path file) {
        if (!Files.isRegularFile(file)) {
            return 0L;
        }
        try {
            return Files.size(file);
        } catch (IOException e) {
            throw new UncheckedIOException("cannot measure the table at " + file, e);
        }
    }

    /**
     * One read of the browse face, answered whole.
     *
     * <p>A failure travels back inside the result rather than out of the call, because that is the
     * contract the caller reads: it inspects the result for an error and raises it afterwards. Throwing
     * from here would arrive as a broken connector instead of as a query that failed.
     */
    private static ExecuteResult<List<Map<String, Object>>> execute(
            TapConnectorContext context, TapExecuteCommand command) {
        ExecuteResult<List<Map<String, Object>>> result = new ExecuteResult<>();
        try {
            return result.result(query(context, command));
        } catch (Throwable failure) {
            return result.error(failure);
        }
    }

    /** The rows one read asks for: the named table, ordered if an order was asked for, cut to the bound. */
    private static List<Map<String, Object>> query(TapConnectorContext context, TapExecuteCommand command) {
        if (!QUERY_COMMAND.equals(command.getCommand())) {
            // The face pins the command name rather than forwarding one, so anything else reaching here
            // is the read having been widened into a general dispatch.
            throw new IllegalArgumentException(
                    "this connector answers '" + QUERY_COMMAND + "', not '" + command.getCommand() + "'");
        }
        Map<String, Object> params = command.getParams() == null ? Map.of() : command.getParams();
        requireEveryRow(params.get("filter"));
        List<Map<String, Object>> rows = new ArrayList<>(rows(file(context, table(params))));
        order(rows, params.get("sort"));
        int bound = bound(params);
        return rows.size() <= bound ? rows : new ArrayList<>(rows.subList(0, bound));
    }

    private static String table(Map<String, Object> params) {
        Object collection = params.get("collection");
        if (collection == null || String.valueOf(collection).isBlank()) {
            throw new IllegalArgumentException("a read names the collection it reads");
        }
        return String.valueOf(collection);
    }

    /**
     * Accepts the filter meaning "every row" and refuses every other one, by design.
     *
     * <p>This connector could evaluate the operators over its own rows, and deliberately does not. Every
     * column here is text, so its comparisons would order and match differently from a real backend's
     * typed ones — and a specification that passed on those semantics would be asserting this class's
     * reading of a filter rather than the product's. Refusing keeps that impossible: a specification
     * needing a filter witnessed end to end fails here, loudly, instead of passing on a second truth.
     */
    private static void requireEveryRow(Object filter) {
        if (filter instanceof Map<?, ?> document && document.isEmpty()) {
            return;
        }
        throw new UnsupportedOperationException(
                "this connector answers unfiltered reads only, and was sent the filter " + filter
                        + "; evaluating one here would assert this connector's semantics, not the product's");
    }

    /**
     * Puts the rows in the asked-for order, or leaves them in the one the file has.
     *
     * <p>Lexicographic, because every column this connector reports is text and there is nothing else it
     * could honestly sort on. A specification ordering by a field must therefore seed values that order
     * the same way as strings.
     */
    private static void order(List<Map<String, Object>> rows, Object sort) {
        if (sort == null) {
            return;
        }
        if (!(sort instanceof Map<?, ?> ordering) || ordering.size() != 1) {
            throw new IllegalArgumentException("a read orders by exactly one field, and was sent " + sort);
        }
        Map.Entry<?, ?> only = ordering.entrySet().iterator().next();
        String field = String.valueOf(only.getKey());
        Comparator<Map<String, Object>> byField = Comparator.comparing(row -> text(row.get(field)));
        boolean descending = only.getValue() instanceof Number direction && direction.intValue() < 0;
        rows.sort(descending ? byField.reversed() : byField);
    }

    /** The number of rows the caller will take. Absent is not a reading: an unbounded read is not asked for. */
    private static int bound(Map<String, Object> params) {
        if (!(params.get("limit") instanceof Number limit)) {
            throw new IllegalArgumentException(
                    "a read carries the number of rows it wants, and was sent " + params.get("limit"));
        }
        return Math.max(0, limit.intValue());
    }

    private static String text(Object value) {
        return value == null ? "" : String.valueOf(value);
    }

    // ---- the format ------------------------------------------------------------------------------

    private static List<String> header(Path file) {
        List<String> lines = read(file);
        return lines.isEmpty() ? List.of() : columns(lines.get(0));
    }

    /** Every row of the file, each a column-to-value map in header order. Absent file, no rows. */
    private static List<Map<String, Object>> rows(Path file) {
        List<String> lines = read(file);
        if (lines.isEmpty()) {
            return List.of();
        }
        List<String> header = columns(lines.get(0));
        List<Map<String, Object>> rows = new ArrayList<>();
        for (String line : lines.subList(1, lines.size())) {
            if (line.isBlank()) {
                continue;
            }
            List<String> values = columns(line);
            Map<String, Object> row = new LinkedHashMap<>();
            for (int column = 0; column < header.size(); column++) {
                row.put(header.get(column), column < values.size() ? values.get(column) : null);
            }
            rows.add(row);
        }
        return rows;
    }

    private static List<String> columns(String line) {
        List<String> columns = new ArrayList<>();
        for (String column : line.split(",", -1)) {
            columns.add(column.trim());
        }
        return columns;
    }

    /**
     * Replaces the table's file with the given rows in one step.
     *
     * <p>The content is staged beside the file it replaces and moved into place, rather than written over
     * it. A file opened for writing is emptied before the text lands, so an in-place rewrite is a table
     * that observably holds nothing for the length of the write while every row it holds is still there -
     * and that reading is the one a count taken by anyone else cannot tell apart from a run that wrote
     * nothing at all. A move is the one step a reader cannot land inside.
     *
     * <p>The staged name deliberately does not end in the format's suffix, and is not where a table is
     * looked for: a directory listing made mid-write sees exactly the tables that have been written,
     * never a half-written one being called a table. A staging file left behind by a crash is therefore
     * not a table either, and the next write of that table does not collide with it.
     */
    private static void write(Path file, List<String> header, List<Map<String, Object>> rows) {
        StringBuilder text = new StringBuilder(String.join(",", header)).append('\n');
        for (Map<String, Object> row : rows) {
            List<String> values = new ArrayList<>();
            for (String column : header) {
                Object value = row.get(column);
                values.add(value == null ? "" : String.valueOf(value));
            }
            text.append(String.join(",", values)).append('\n');
        }
        try {
            Files.createDirectories(file.getParent());
            Path staged = Files.createTempFile(file.getParent(), "table-", STAGING_SUFFIX);
            try {
                Files.writeString(staged, text.toString());
                publish(staged, file);
            } finally {
                // Nothing reads a staging file, so one a failed write leaves behind is one nothing ever
                // collects. After the move it is already gone, and this call does nothing.
                Files.deleteIfExists(staged);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("cannot write the table at " + file, e);
        }
    }

    /**
     * Puts the staged content where the table is, in one step, with the mode a reader other than this
     * process needs.
     *
     * <p>A temp file is created readable by its owner alone, and a move carries that mode onto the table.
     * The write this replaces left the mode the process's umask gives instead - readable by anyone. These
     * directories are read across users: a build running in a container and a harness running out here
     * share one, each reading what the other wrote. So the staged file is given that mode back before it
     * is moved into place, or a table this process wrote is one the other user cannot open.
     */
    private static void publish(Path staged, Path file) throws IOException {
        try {
            Files.setPosixFilePermissions(staged, PosixFilePermissions.fromString("rw-r--r--"));
        } catch (UnsupportedOperationException noPosixPermissions) {
            // A filesystem that carries no POSIX permissions has nothing to widen.
        }
        Files.move(staged, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    }

    private static List<String> read(Path file) {
        if (!Files.isRegularFile(file)) {
            return List.of();
        }
        try {
            return Files.readAllLines(file);
        } catch (IOException e) {
            throw new UncheckedIOException("cannot read the table at " + file, e);
        }
    }

    private static List<String> tableNames(TapConnectionContext context) {
        Path directory = directory(context);
        if (!Files.isDirectory(directory)) {
            return List.of();
        }
        List<String> names = new ArrayList<>();
        try (Stream<Path> files = Files.list(directory)) {
            for (Path file : (Iterable<Path>) files.sorted()::iterator) {
                String name = file.getFileName().toString();
                if (name.endsWith(SUFFIX)) {
                    names.add(name.substring(0, name.length() - SUFFIX.length()));
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException("cannot list the tables at " + directory, e);
        }
        return names;
    }

    private static Path file(TapConnectionContext context, String table) {
        return directory(context).resolve(table + SUFFIX);
    }

    /** Whether this connection is configured to reject every write. Off unless a target opts in. */
    private static boolean writesRejected(TapConnectionContext context) {
        Object flag = context.getConnectionConfig() == null
                ? null
                : context.getConnectionConfig().getObject(FAIL_WRITES);
        return flag != null && Boolean.parseBoolean(String.valueOf(flag));
    }

    /** Whether this source use is configured to fail its cdc stream. Off unless its node opts in. */
    private static boolean cdcRejected(TapConnectionContext context) {
        Object flag = context.getNodeConfig() == null
                ? null
                : context.getNodeConfig().getObject(FAIL_CDC);
        return flag != null && Boolean.parseBoolean(String.valueOf(flag));
    }

    /**
     * Reads this connector's own class file out of its jar, held part way through while the connection
     * names a {@link #PAUSE_RESOURCE_READ} directory; a connection that names none reads nothing, so every
     * other specification driving this connector is untouched.
     */
    private static void readOwnResourceWhenAsked(TapConnectionContext context) {
        Object configured = context.getConnectionConfig() == null
                ? null
                : context.getConnectionConfig().getObject(PAUSE_RESOURCE_READ);
        if (configured == null || String.valueOf(configured).isBlank()) {
            return;
        }
        Path signals = Path.of(String.valueOf(configured));
        String resource = CsvConnector.class.getName().replace('.', '/') + ".class";
        try (InputStream in = CsvConnector.class.getClassLoader().getResourceAsStream(resource)) {
            if (in == null) {
                throw new IllegalStateException("this connector's jar carries no " + resource);
            }
            in.readNBytes(64);
            Files.writeString(signals.resolve("paused"), "");
            long deadline = System.currentTimeMillis() + PAUSE_LIMIT_MILLIS;
            while (!Files.exists(signals.resolve("resume"))) {
                if (System.currentTimeMillis() > deadline) {
                    throw new IllegalStateException("a held resource read was never told to go on");
                }
                if (!pausedBetweenPolls(20)) {
                    throw new IllegalStateException("a held resource read was interrupted");
                }
            }
            in.readAllBytes();
        } catch (IOException failure) {
            throw new UncheckedIOException("reading this connector's own " + resource, failure);
        }
    }

    /**
     * The one pause this connector takes, between two looks at something it is waiting for: the tail's next
     * look at its files, and a held read's next look for the signal to go on. Answers false when interrupted,
     * with the interrupt kept for whoever asks next.
     */
    protected static boolean pausedBetweenPolls(long millis) {
        try {
            Thread.sleep(millis);
            return true;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private static boolean passwordRequired(TapConnectionContext context) {
        Object flag = context.getConnectionConfig() == null
                ? null
                : context.getConnectionConfig().getObject(REQUIRE_PASSWORD);
        return flag != null && Boolean.parseBoolean(String.valueOf(flag));
    }

    private static boolean passwordPresent(TapConnectionContext context) {
        Object password = context.getConnectionConfig() == null
                ? null
                : context.getConnectionConfig().getObject("password");
        return password != null && !String.valueOf(password).isBlank();
    }

    private static boolean transportCredentialsRequired(TapConnectionContext context) {
        Object required = context.getConnectionConfig() == null
                ? null
                : context.getConnectionConfig().getObject(REQUIRE_TRANSPORT_CREDENTIALS);
        return required != null && Boolean.parseBoolean(String.valueOf(required));
    }

    private static boolean transportCredentialsPresent(TapConnectionContext context) {
        if (context.getConnectionConfig() == null) return false;
        Object sslKey = context.getConnectionConfig().getObject("sslKey");
        Object sslKeyPassword = context.getConnectionConfig().getObject("sslKeyPassword");
        Object tapdata = context.getConnectionConfig().getObject("__TAPDATA");
        Object sshPassword = tapdata instanceof Map<?, ?> nested ? nested.get("sshPassword") : null;
        return present(sslKey) && present(sslKeyPassword) && present(sshPassword);
    }

    private static boolean present(Object value) {
        return value != null && !String.valueOf(value).isBlank();
    }

    /**
     * Notes one batch of rows this connector handed over, when the connection asks to be witnessed.
     *
     * <p>Appended with a single write to a file of this process's own, which is what makes the ledger
     * safe to keep while more than one process reads the same directory: nothing is shared to race over.
     * A connection that named no witness directory notes nothing, so every other specification driving
     * this connector is untouched.
     */
    private void noteRead(TapConnectionContext context, String phase, String table, long value) {
        noteWitness(context, READ_WITNESS, phase, table, value);
    }

    private void noteWitness(TapConnectionContext context, String setting, String phase, String table, long value) {
        Object configured = context.getConnectionConfig() == null
                ? null
                : context.getConnectionConfig().getObject(setting);
        if (configured == null || String.valueOf(configured).isBlank()) {
            return;
        }
        long pid = ProcessHandle.current().pid();
        String ledgerType = phase.equals("offsets") ? "offsets" : "reads";
        Path directory = Path.of(String.valueOf(configured));
        Path ledger = directory.resolve(witnessPrefix(directory) + ledgerType + "-" + pid + ".tsv");
        String line = pid + "\t" + phase + "\t" + table + "\t" + value + System.lineSeparator();
        try {
            Files.createDirectories(ledger.getParent());
            try (FileOutputStream out = new FileOutputStream(ledger.toFile(), true)) {
                out.write(line.getBytes(StandardCharsets.UTF_8));
            }
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    /** Specialized fixtures may separate readers sharing the same process and directory. */
    protected String witnessPrefix(Path directory) {
        return "";
    }

    private static Path directory(TapConnectionContext context) {
        Object uri = context.getConnectionConfig() == null ? null : context.getConnectionConfig().getObject(URI);
        if (uri == null || String.valueOf(uri).isBlank()) {
            throw new IllegalArgumentException("this connector reads a directory named by the '" + URI + "' setting");
        }
        return Path.of(String.valueOf(uri));
    }
}
